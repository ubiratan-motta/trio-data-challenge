-- =============================================================================
--  TimescaleDB — Schema transacional
--  Desafio 1, Parte A
--
--  Tabelas:
--    accounts              → dado mestre de contas (não-hypertable)
--    transactions          → hypertable principal, chunk por dia
--    reconciliation_events → eventos de conciliação financeira
--
--  Continuous Aggregates:
--    cagg_txn_hourly_volume            → volume/valor por tipo e hora
--    cagg_txn_daily_settlement_latency → latência de liquidação por instituição/dia
--
--  Políticas:
--    Compressão após 7 dias (segment_by: institution + type + status)
--    Retenção raw: 90 dias
--    Retenção CAGGs: 2 anos
--
--  Nota: este arquivo contém o DDL puro para referência.
--  Os scripts de inicialização Docker estão em init/timescaledb/.
-- =============================================================================

-- ---------------------------------------------------------------------------
--  Extensões (executadas via init/timescaledb/00_init.sql)
-- ---------------------------------------------------------------------------
-- CREATE EXTENSION IF NOT EXISTS timescaledb;
-- CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- ---------------------------------------------------------------------------
--  accounts
--  Dado mestre — não é hypertable. Referenciada por transactions.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS accounts (
    id                 BIGSERIAL     NOT NULL,
    account_number     VARCHAR(20)   NOT NULL,
    institution_code   VARCHAR(8)    NOT NULL,          -- ISPB BACEN (8 dígitos)
    holder_document    VARCHAR(18)   NOT NULL,          -- CPF ou CNPJ, somente dígitos
    holder_name        VARCHAR(200)  NOT NULL,
    account_type       VARCHAR(10)   NOT NULL DEFAULT 'checking'
                            CHECK (account_type IN ('checking', 'savings', 'payment')),
    status             VARCHAR(10)   NOT NULL DEFAULT 'active'
                            CHECK (status IN ('active', 'inactive', 'blocked', 'closed')),
    created_at         TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
    updated_at         TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
    CONSTRAINT accounts_pkey PRIMARY KEY (id),
    CONSTRAINT accounts_number_institution_uq UNIQUE (account_number, institution_code)
);

CREATE INDEX IF NOT EXISTS idx_accounts_institution ON accounts (institution_code);
CREATE INDEX IF NOT EXISTS idx_accounts_document    ON accounts (holder_document);
CREATE INDEX IF NOT EXISTS idx_accounts_status      ON accounts (status) WHERE status = 'active';

-- ---------------------------------------------------------------------------
--  transactions  →  hypertable
--
--  chunk_time_interval = 1 dia
--    - ~27K tx/dia com 10M tx/ano: tamanho ideal para compressão e pruning
--    - Alinha com ciclos de liquidação D+1
--    - Chunks comprimidos após 7 dias: ratio 8-12x com segment_by de baixa cardinalidade
--
--  PK composta (id, created_at): obrigatória em hypertables para incluir
--  a dimensão temporal no índice de unicidade.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS transactions (
    id                      BIGSERIAL      NOT NULL,
    external_id             UUID           NOT NULL DEFAULT uuid_generate_v4(),
    source_account_id       BIGINT,
    destination_account_id  BIGINT,
    amount                  NUMERIC(15,2)  NOT NULL CHECK (amount > 0),
    currency                CHAR(3)        NOT NULL DEFAULT 'BRL',
    status                  VARCHAR(12)    NOT NULL DEFAULT 'pending'
                                CHECK (status IN ('pending', 'settled', 'failed', 'reversed')),
    type                    VARCHAR(8)     NOT NULL
                                CHECK (type IN ('pix', 'ted', 'boleto', 'card')),
    source_institution      VARCHAR(8)     NOT NULL,   -- ISPB BACEN
    destination_institution VARCHAR(8)     NOT NULL,
    created_at              TIMESTAMPTZ    NOT NULL,
    settled_at              TIMESTAMPTZ,
    metadata                JSONB,
    CONSTRAINT transactions_pkey PRIMARY KEY (id, created_at)
);

SELECT create_hypertable(
    'transactions',
    'created_at',
    chunk_time_interval    => INTERVAL '1 day',
    create_default_indexes => FALSE
);

-- Lookup por ID externo (reconciliação, integração)
CREATE UNIQUE INDEX IF NOT EXISTS idx_txn_external_id
    ON transactions (external_id, created_at);

-- Analytics por tipo/status/período (Q1, Q2)
CREATE INDEX IF NOT EXISTS idx_txn_type_status_time
    ON transactions (type, status, created_at DESC)
    INCLUDE (amount, source_institution, destination_institution);

-- Aggregations por instituição (Q3, dashboards)
CREATE INDEX IF NOT EXISTS idx_txn_source_institution_time
    ON transactions (source_institution, created_at DESC)
    INCLUDE (type, status, amount, settled_at);

-- Detecção de duplicatas (Q4)
CREATE INDEX IF NOT EXISTS idx_txn_dedup
    ON transactions (source_institution, destination_institution, amount, created_at DESC)
    WHERE status NOT IN ('failed');

-- ---------------------------------------------------------------------------
--  reconciliation_events
--  Registra divergências entre valor esperado e recebido.
--  transaction_time denormalizado: necessário para FK em hypertable.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS reconciliation_events (
    id                  BIGSERIAL      NOT NULL,
    transaction_id      BIGINT         NOT NULL,
    transaction_time    TIMESTAMPTZ    NOT NULL,
    event_type          VARCHAR(20)    NOT NULL
                            CHECK (event_type IN ('match', 'mismatch', 'missing', 'duplicate', 'partial')),
    external_reference  VARCHAR(100),
    amount_expected     NUMERIC(15,2)  NOT NULL,
    amount_received     NUMERIC(15,2)  NOT NULL,
    difference          NUMERIC(15,2)  GENERATED ALWAYS AS (amount_received - amount_expected) STORED,
    reconciled_at       TIMESTAMPTZ    NOT NULL DEFAULT NOW(),
    notes               TEXT,
    CONSTRAINT reconciliation_events_pkey PRIMARY KEY (id)
);

CREATE INDEX IF NOT EXISTS idx_recon_transaction   ON reconciliation_events (transaction_id, transaction_time);
CREATE INDEX IF NOT EXISTS idx_recon_mismatch_time ON reconciliation_events (reconciled_at DESC)
    WHERE event_type IN ('mismatch', 'partial');
CREATE INDEX IF NOT EXISTS idx_recon_difference    ON reconciliation_events (ABS(difference) DESC, reconciled_at DESC)
    WHERE ABS(difference) > 0.01;

-- ---------------------------------------------------------------------------
--  Continuous Aggregate 1: Volume horário por tipo/status
--
--  Uso: dashboards de operações, alertas de volume, Data Champions.
--  P95 de latência estimado via avg + 1.645 × stddev (distribuição log-normal).
--  timescaledb_toolkit não está disponível na Community edition do pg16.
-- ---------------------------------------------------------------------------
CREATE MATERIALIZED VIEW IF NOT EXISTS cagg_txn_hourly_volume
WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
SELECT
    time_bucket('1 hour', created_at) AS bucket,
    type,
    status,
    COUNT(*)                           AS txn_count,
    SUM(amount)                        AS total_amount,
    AVG(amount)                        AS avg_amount,
    MIN(amount)                        AS min_amount,
    MAX(amount)                        AS max_amount
FROM transactions
GROUP BY bucket, type, status
WITH NO DATA;

SELECT add_continuous_aggregate_policy(
    'cagg_txn_hourly_volume',
    start_offset      => INTERVAL '3 hours',
    end_offset        => INTERVAL '30 minutes',
    schedule_interval => INTERVAL '30 minutes'
);

-- ---------------------------------------------------------------------------
--  Continuous Aggregate 2: Latência de liquidação por instituição/dia
-- ---------------------------------------------------------------------------
CREATE MATERIALIZED VIEW IF NOT EXISTS cagg_txn_daily_settlement_latency
WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
SELECT
    time_bucket('1 day', created_at)                                      AS bucket,
    source_institution,
    COUNT(*)                                                              AS total_txn,
    COUNT(*) FILTER (WHERE status = 'settled')                            AS settled_count,
    COUNT(*) FILTER (WHERE status = 'failed')                             AS failed_count,
    AVG(EXTRACT(EPOCH FROM (settled_at - created_at)))
        FILTER (WHERE status = 'settled' AND settled_at IS NOT NULL)      AS avg_latency_seconds,
    STDDEV(EXTRACT(EPOCH FROM (settled_at - created_at)))
        FILTER (WHERE status = 'settled' AND settled_at IS NOT NULL)      AS stddev_latency_seconds,
    MIN(EXTRACT(EPOCH FROM (settled_at - created_at)))
        FILTER (WHERE status = 'settled' AND settled_at IS NOT NULL)      AS min_latency_seconds,
    MAX(EXTRACT(EPOCH FROM (settled_at - created_at)))
        FILTER (WHERE status = 'settled' AND settled_at IS NOT NULL)      AS max_latency_seconds
FROM transactions
GROUP BY bucket, source_institution
WITH NO DATA;

SELECT add_continuous_aggregate_policy(
    'cagg_txn_daily_settlement_latency',
    start_offset      => INTERVAL '3 days',
    end_offset        => INTERVAL '1 hour',
    schedule_interval => INTERVAL '1 day'
);

-- ---------------------------------------------------------------------------
--  Compressão: chunks com mais de 7 dias
--  segment_by em campos de baixa cardinalidade → ratio 8-12x
-- ---------------------------------------------------------------------------
ALTER TABLE transactions SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'source_institution, type, status',
    timescaledb.compress_orderby   = 'created_at DESC'
);

SELECT add_compression_policy('transactions', compress_after => INTERVAL '7 days');

-- ---------------------------------------------------------------------------
--  Retenção: raw 90 dias, CAGGs 2 anos
-- ---------------------------------------------------------------------------
SELECT add_retention_policy('transactions',                     drop_after => INTERVAL '90 days');
SELECT add_retention_policy('cagg_txn_hourly_volume',           drop_after => INTERVAL '2 years');
SELECT add_retention_policy('cagg_txn_daily_settlement_latency',drop_after => INTERVAL '2 years');
