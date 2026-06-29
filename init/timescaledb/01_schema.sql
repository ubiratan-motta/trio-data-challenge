-- =============================================================================
--  TimescaleDB — Schema transacional (Desafio 1, Parte A)
--
--  Modelo de dados para processamento de pagamentos:
--    - accounts:               contas de origem/destino
--    - transactions:           hypertable principal (chunk por dia)
--    - reconciliation_events:  divergências e conciliações
--
--  Decisões de modelagem:
--    • transactions como hypertable com chunk_time_interval = 1 day
--      Justificativa: com ~2.7K tx/dia (1M/ano) a ~27K tx/dia (10M/ano),
--      chunks diários são a granularidade ideal — pequenos o suficiente para
--      compressão eficiente e para pruning temporal preciso, mas não tão
--      pequenos que gerem overhead de metadados.
--    • PK composta (id, created_at): obrigatória em hypertables para que o
--      particionamento temporal seja incluído no índice de unicidade.
--    • holder_document armazena CPF (11 dígitos) ou CNPJ (14 dígitos)
--      conforme ISO 20022 naming convention (identificador do titular).
-- =============================================================================

-- ---------------------------------------------------------------------------
--  Tabela: accounts
--  Referência de contas. Não é hypertable (dado mestre, não série temporal).
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS accounts (
    id                 BIGSERIAL     NOT NULL,
    account_number     VARCHAR(20)   NOT NULL,
    institution_code   VARCHAR(8)    NOT NULL,          -- ISPB do BACEN (8 dígitos)
    holder_document    VARCHAR(18)   NOT NULL,          -- CPF (xxx.xxx.xxx-xx) ou CNPJ
    holder_name        VARCHAR(200)  NOT NULL,
    account_type       VARCHAR(10)   NOT NULL DEFAULT 'checking'
                            CONSTRAINT accounts_type_chk
                            CHECK (account_type IN ('checking', 'savings', 'payment')),
    status             VARCHAR(10)   NOT NULL DEFAULT 'active'
                            CONSTRAINT accounts_status_chk
                            CHECK (status IN ('active', 'inactive', 'blocked', 'closed')),
    created_at         TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
    updated_at         TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
    CONSTRAINT accounts_pkey PRIMARY KEY (id),
    CONSTRAINT accounts_number_institution_uq UNIQUE (account_number, institution_code)
);

CREATE INDEX IF NOT EXISTS idx_accounts_institution   ON accounts (institution_code);
CREATE INDEX IF NOT EXISTS idx_accounts_document      ON accounts (holder_document);
CREATE INDEX IF NOT EXISTS idx_accounts_status        ON accounts (status) WHERE status = 'active';

COMMENT ON TABLE  accounts IS 'Contas de origem e destino das transações financeiras';
COMMENT ON COLUMN accounts.institution_code IS 'Código ISPB (8 dígitos) conforme BACEN';
COMMENT ON COLUMN accounts.holder_document  IS 'CPF (11 dígitos) ou CNPJ (14 dígitos) sem formatação';

-- ---------------------------------------------------------------------------
--  Tabela: transactions  →  hypertable
--  Particionamento temporal por created_at com chunk de 1 dia.
--
--  Motivo chunk = 1 dia (e não 7 dias padrão):
--    - Compressão de chunks com > 7 dias beneficia-se de chunks menores
--      (menor amplificação de escrita na compressão)
--    - Pruning de queries filtradas por range diário é mais preciso
--    - Com 10M transações/ano: ~27.4K rows/chunk — tamanho ótimo para
--      leitura sequencial e paralelismo de chunks
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS transactions (
    id                      BIGSERIAL      NOT NULL,
    external_id             UUID           NOT NULL DEFAULT uuid_generate_v4(),
    source_account_id       BIGINT,
    destination_account_id  BIGINT,
    amount                  NUMERIC(15,2)  NOT NULL CONSTRAINT txn_amount_positive CHECK (amount > 0),
    currency                CHAR(3)        NOT NULL DEFAULT 'BRL',
    status                  VARCHAR(12)    NOT NULL DEFAULT 'pending'
                                CONSTRAINT txn_status_chk
                                CHECK (status IN ('pending', 'settled', 'failed', 'reversed')),
    type                    VARCHAR(8)     NOT NULL
                                CONSTRAINT txn_type_chk
                                CHECK (type IN ('pix', 'ted', 'boleto', 'card')),
    source_institution      VARCHAR(8)     NOT NULL,   -- ISPB do BACEN
    destination_institution VARCHAR(8)     NOT NULL,
    created_at              TIMESTAMPTZ    NOT NULL,
    settled_at              TIMESTAMPTZ,
    metadata                JSONB,
    CONSTRAINT transactions_pkey PRIMARY KEY (id, created_at)
);

-- Converter para hypertable — particionamento temporal por created_at
-- chunk_time_interval = 1 day (justificativa acima)
SELECT create_hypertable(
    'transactions',
    'created_at',
    chunk_time_interval  => INTERVAL '1 day',
    create_default_indexes => FALSE  -- criaremos índices explícitos abaixo
);

-- ---------------------------------------------------------------------------
--  Índices de transactions
--  Estratégia: cobrir os 4 padrões de consulta mais frequentes
--    1. Busca por external_id (lookup por ID externo — reconciliação, APIs)
--    2. Filtro por tipo + status + período (Q1, analytics)
--    3. Filtro por instituição de origem + período (Q3, dashboards)
--    4. Detecção de duplicatas (Q4 — mesmo valor/origem/destino/janela)
-- ---------------------------------------------------------------------------

-- Lookup por external_id (frequente em reconciliação e integração)
CREATE UNIQUE INDEX IF NOT EXISTS idx_txn_external_id
    ON transactions (external_id, created_at);

-- Filtros analíticos: tipo + status + tempo (cobre Q1, Q2)
CREATE INDEX IF NOT EXISTS idx_txn_type_status_time
    ON transactions (type, status, created_at DESC)
    INCLUDE (amount, source_institution, destination_institution);

-- Aggregations por instituição de origem (cobre Q3, dashboards)
CREATE INDEX IF NOT EXISTS idx_txn_source_institution_time
    ON transactions (source_institution, created_at DESC)
    INCLUDE (type, status, amount, settled_at);

-- Detecção de duplicatas (cobre Q4)
CREATE INDEX IF NOT EXISTS idx_txn_dedup
    ON transactions (source_institution, destination_institution, amount, created_at DESC)
    WHERE status NOT IN ('failed');

-- Conta de destino + tempo (Q2 — reconciliação com dados de conta)
CREATE INDEX IF NOT EXISTS idx_txn_source_account
    ON transactions (source_account_id, created_at DESC)
    WHERE source_account_id IS NOT NULL;

-- ---------------------------------------------------------------------------
--  Tabela: reconciliation_events
--  Registra eventos de conciliação financeira.
--  transaction_time é denormalizado para suportar lookups na hypertable.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS reconciliation_events (
    id                  BIGSERIAL      NOT NULL,
    transaction_id      BIGINT         NOT NULL,
    transaction_time    TIMESTAMPTZ    NOT NULL,  -- denormalizado para FK em hypertable
    event_type          VARCHAR(20)    NOT NULL
                            CONSTRAINT recon_event_type_chk
                            CHECK (event_type IN ('match', 'mismatch', 'missing', 'duplicate', 'partial')),
    external_reference  VARCHAR(100),
    amount_expected     NUMERIC(15,2)  NOT NULL,
    amount_received     NUMERIC(15,2)  NOT NULL,
    difference          NUMERIC(15,2)  GENERATED ALWAYS AS (amount_received - amount_expected) STORED,
    reconciled_at       TIMESTAMPTZ    NOT NULL DEFAULT NOW(),
    notes               TEXT,
    CONSTRAINT reconciliation_events_pkey PRIMARY KEY (id)
);

CREATE INDEX IF NOT EXISTS idx_recon_transaction    ON reconciliation_events (transaction_id, transaction_time);
CREATE INDEX IF NOT EXISTS idx_recon_mismatch_time  ON reconciliation_events (reconciled_at DESC)
    WHERE event_type IN ('mismatch', 'partial');
CREATE INDEX IF NOT EXISTS idx_recon_difference     ON reconciliation_events (ABS(difference) DESC, reconciled_at DESC)
    WHERE ABS(difference) > 0.01;

COMMENT ON TABLE  reconciliation_events IS 'Eventos de conciliação financeira entre valor esperado e recebido';
COMMENT ON COLUMN reconciliation_events.difference IS 'amount_received - amount_expected (coluna gerada)';
