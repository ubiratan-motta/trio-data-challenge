-- =============================================================================
--  ClickHouse — Schema analítico (Desafio 1, Parte C)
--
--  Sequência de execução (ordem alfabética do arquivo):
--    00_init.sql  → database + tabelas principais + materialized views + dictionaries
--
--  Decisões de engine:
--    transactions       → ReplacingMergeTree(_updated_at)
--      Justificativa: transações mudam de status (pending→settled/failed/reversed).
--      Debezium envia UPDATEs como novos registros. A engine mantém apenas
--      a versão mais recente por (id, created_at) após o merge em background.
--      Para consistência imediata: usar SELECT ... FINAL.
--
--    mv_daily_summary_target  → AggregatingMergeTree
--      Materialized views acumulam estado parcial; AggregatingMergeTree
--      combina os estados eficientemente no merge.
--
--  Particionamento: PARTITION BY toYYYYMM(created_at)
--    - Partições mensais alinham com ciclos de relatório
--    - Partition pruning eficiente para queries por período
--    - ~833K rows/partição com 10M rows/ano (tamanho saudável para CH)
--
--  ORDER BY: (source_institution, type, created_at, id)
--    - source_institution primeiro: analytics por instituição são o padrão
--      mais frequente (dashboards, alertas, reconciliação)
--    - type segundo: filtros por tipo de pagamento (Pix, TED, etc)
--    - created_at: leituras sequenciais por tempo (series temporais, ranges)
--    - id: desambiguação para unicidade dentro do ReplacingMergeTree
-- =============================================================================

CREATE DATABASE IF NOT EXISTS trio_analytics;

-- ---------------------------------------------------------------------------
--  Tabela: institutions (espelho do legado PostgreSQL)
--  Atualizada pelo pipeline de dados de referência via Debezium
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS trio_analytics.institutions
(
    id                      Int32,
    institution_code        FixedString(8),
    ispb                    FixedString(8),
    name                    String,
    short_name              Nullable(String),
    cnpj                    FixedString(14),
    institution_type        LowCardinality(String),
    status                  LowCardinality(String),
    max_daily_volume        Nullable(Decimal(18,2)),
    settlement_window_hours Int16,
    supports_pix            UInt8,
    supports_ted            UInt8,
    supports_boleto         UInt8,
    api_endpoint            Nullable(String),
    onboarded_at            DateTime64(3, 'America/Sao_Paulo'),
    created_at              DateTime64(3, 'America/Sao_Paulo'),
    updated_at              DateTime64(3, 'America/Sao_Paulo'),
    _deleted                UInt8 DEFAULT 0
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (institution_code)
SETTINGS index_granularity = 8192;

-- ---------------------------------------------------------------------------
--  Tabela: accounts (espelho do TimescaleDB transacional)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS trio_analytics.accounts
(
    id               Int64,
    account_number   String,
    institution_code FixedString(8),
    holder_document  String,
    holder_name      String,
    account_type     LowCardinality(String),
    status           LowCardinality(String),
    created_at       DateTime64(3, 'America/Sao_Paulo'),
    updated_at       DateTime64(3, 'America/Sao_Paulo'),
    _deleted         UInt8 DEFAULT 0
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (id)
SETTINGS index_granularity = 8192;

-- ---------------------------------------------------------------------------
--  Tabela principal: transactions
--
--  Compressão por coluna:
--    - LowCardinality para status/type/currency: compressão de dicionário
--      automática, lookup O(1) — ideal para colunas com < 10K valores únicos
--    - CODEC(Delta, ZSTD(3)) para created_at: delta encoding para timestamps
--      sequenciais comprime ~10x melhor que ZSTD puro
--    - CODEC(Delta, ZSTD(3)) para amount: Delta + ZSTD para Decimal monetário
--      (Gorilla só aceita Float32/Float64; Decimal usa Delta para boa compressão)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS trio_analytics.transactions
(
    id                      Int64,
    external_id             UUID,
    source_account_id       Nullable(Int64),
    destination_account_id  Nullable(Int64),
    amount                  Decimal(15, 2)   CODEC(Delta, ZSTD(3)),
    currency                FixedString(3)   DEFAULT 'BRL',
    status                  LowCardinality(String),
    type                    LowCardinality(String),
    source_institution      LowCardinality(String),
    destination_institution LowCardinality(String),
    created_at              DateTime64(3, 'America/Sao_Paulo') CODEC(Delta, ZSTD(3)),
    settled_at              Nullable(DateTime64(3, 'America/Sao_Paulo')) CODEC(Delta, ZSTD(3)),
    metadata                String           DEFAULT '{}',
    _updated_at             DateTime64(3, 'America/Sao_Paulo') DEFAULT now64(),
    _deleted                UInt8            DEFAULT 0
)
ENGINE = ReplacingMergeTree(_updated_at)
PARTITION BY toYYYYMM(created_at)
ORDER BY (source_institution, type, created_at, id)
SETTINGS index_granularity = 8192, merge_with_ttl_timeout = 3600;

-- ---------------------------------------------------------------------------
--  Tabela: reconciliation_events (espelho do TimescaleDB)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS trio_analytics.reconciliation_events
(
    id                  Int64,
    transaction_id      Int64,
    transaction_time    DateTime64(3, 'America/Sao_Paulo'),
    event_type          LowCardinality(String),
    external_reference  Nullable(String),
    amount_expected     Decimal(15, 2),
    amount_received     Decimal(15, 2),
    difference          Decimal(15, 2),
    reconciled_at       DateTime64(3, 'America/Sao_Paulo'),
    notes               Nullable(String),
    _updated_at         DateTime64(3, 'America/Sao_Paulo') DEFAULT now64()
)
ENGINE = ReplacingMergeTree(_updated_at)
PARTITION BY toYYYYMM(reconciled_at)
ORDER BY (reconciled_at, transaction_id, id)
SETTINGS index_granularity = 8192;

-- ===========================================================================
--  MATERIALIZED VIEWS
-- ===========================================================================

-- ---------------------------------------------------------------------------
--  MV 1: Resumo diário por instituição e tipo de transação
--
--  Padrão: AggregatingMergeTree + State functions
--  Permite merge incremental eficiente e queries com Merge suffix functions
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS trio_analytics.mv_daily_institution_summary
(
    date         Date,
    institution  LowCardinality(String),
    type         LowCardinality(String),
    txn_count    AggregateFunction(count),
    total_amount AggregateFunction(sum, Decimal(15, 2)),
    avg_amount   AggregateFunction(avg, Decimal(15, 2)),
    p95_amount   AggregateFunction(quantile(0.95), Decimal(15, 2))
)
ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMM(date)
ORDER BY (date, institution, type)
SETTINGS index_granularity = 8192;

CREATE MATERIALIZED VIEW IF NOT EXISTS trio_analytics.mv_daily_institution_summary_mv
TO trio_analytics.mv_daily_institution_summary
AS SELECT
    toDate(created_at)              AS date,
    source_institution              AS institution,
    type,
    countState()                    AS txn_count,
    sumState(amount)                AS total_amount,
    avgState(amount)                AS avg_amount,
    quantileState(0.95)(amount)     AS p95_amount
FROM trio_analytics.transactions
GROUP BY date, institution, type;

-- ---------------------------------------------------------------------------
--  MV 2: Funil de status de transações (pending → settled/failed/reversed)
--  Calcula tempo médio em cada estágio por tipo e dia
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS trio_analytics.mv_transaction_funnel
(
    date                    Date,
    type                    LowCardinality(String),
    pending_count           AggregateFunction(count),
    settled_count           AggregateFunction(count),
    failed_count            AggregateFunction(count),
    reversed_count          AggregateFunction(count),
    avg_settlement_seconds  AggregateFunction(avg, Float64)
)
ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMM(date)
ORDER BY (date, type)
SETTINGS index_granularity = 8192;

CREATE MATERIALIZED VIEW IF NOT EXISTS trio_analytics.mv_transaction_funnel_mv
TO trio_analytics.mv_transaction_funnel
AS SELECT
    toDate(created_at)                                                      AS date,
    type,
    countStateIf(status = 'pending')                                        AS pending_count,
    countStateIf(status = 'settled')                                        AS settled_count,
    countStateIf(status = 'failed')                                         AS failed_count,
    countStateIf(status = 'reversed')                                       AS reversed_count,
    avgStateIf(
        toFloat64(dateDiff('second', created_at, settled_at)),
        status = 'settled' AND settled_at IS NOT NULL
    )                                                                       AS avg_settlement_seconds
FROM trio_analytics.transactions
GROUP BY date, type;

-- ===========================================================================
--  DICTIONARY: institutions
--
--  Por que Dictionary ao invés de JOIN?
--    - Dictionaries são carregados em memória e atualizados periodicamente
--    - JOIN em ClickHouse carrega a tabela de lookup a cada query
--    - Para tabelas de referência pequenas e estáveis (< 100K linhas),
--      dictionary lookup é O(1) e não gera I/O adicional por query
--    - Com LIFETIME, o dictionary se auto-atualiza sem impacto nas queries
--
--  Fonte: tabela institutions do próprio ClickHouse (alimentada pelo pipeline)
--  Em produção: SOURCE(CLICKHOUSE(...)) ou SOURCE(HTTP(...)) para fonte externa
-- ===========================================================================
CREATE DICTIONARY IF NOT EXISTS trio_analytics.dict_institutions
(
    institution_code  String,
    name              String,
    short_name        String,
    institution_type  String,
    status            String,
    settlement_window_hours Int16,
    supports_pix      UInt8,
    supports_ted      UInt8
)
PRIMARY KEY institution_code
SOURCE(CLICKHOUSE(
    TABLE 'institutions'
    DB 'trio_analytics'
    USER 'trio'
    PASSWORD 'trio2024'
))
LAYOUT(HASHED())
LIFETIME(MIN 300 MAX 600);

-- Seed inicial de instituições no ClickHouse (espelho do PostgreSQL legado)
INSERT INTO trio_analytics.institutions
    (id, institution_code, ispb, name, short_name, cnpj, institution_type, status,
     settlement_window_hours, supports_pix, supports_ted, supports_boleto, onboarded_at, created_at, updated_at)
VALUES
    (1,  '00000000', '00000000', 'Banco do Brasil S.A.',                    'BB',        '00000000000191', 'bank',                'active', 4,  1, 1, 1, now(), now(), now()),
    (2,  '60746948', '60746948', 'Banco Bradesco S.A.',                     'Bradesco',  '60746948000112', 'bank',                'active', 4,  1, 1, 1, now(), now(), now()),
    (3,  '60701190', '60701190', 'Itaú Unibanco S.A.',                      'Itaú',      '60701190000104', 'bank',                'active', 4,  1, 1, 1, now(), now(), now()),
    (4,  '90400888', '90400888', 'Banco Santander (Brasil) S.A.',           'Santander', '90400888000142', 'bank',                'active', 4,  1, 1, 1, now(), now(), now()),
    (5,  '33172537', '33172537', 'Caixa Econômica Federal',                 'Caixa',     '00360305000104', 'bank',                'active', 6,  1, 1, 1, now(), now(), now()),
    (6,  '18236120', '18236120', 'Nu Pagamentos S.A. - Nubank',             'Nubank',    '18236120000158', 'payment_institution', 'active', 2,  1, 0, 0, now(), now(), now()),
    (7,  '13140088', '13140088', 'Banco Inter S.A.',                        'Inter',     '00416968000101', 'bank',                'active', 4,  1, 1, 1, now(), now(), now()),
    (8,  '10573521', '10573521', 'PagSeguro Internet S.A.',                  'PagBank',   '08561701000101', 'payment_institution', 'active', 2,  1, 0, 0, now(), now(), now()),
    (9,  '32997490', '32997490', 'Pix Force Instituição de Pagamento',      'PixForce',  '32997490000134', 'payment_institution', 'active', 1,  1, 0, 0, now(), now(), now()),
    (10, '26264220', '26264220', 'Banco Neon S.A.',                         'Neon',      '20855875000182', 'bank',                'active', 4,  1, 1, 0, now(), now(), now()),
    (11, '21018182', '21018182', 'Banco Votorantim S.A.',                   'BV',        '59588111000103', 'bank',                'active', 8,  1, 1, 0, now(), now(), now()),
    (12, '07679404', '07679404', 'Banco BTG Pactual S.A.',                  'BTG',       '30306294000145', 'bank',                'active', 8,  1, 1, 0, now(), now(), now()),
    (13, '58616418', '58616418', 'Banco XP S.A.',                           'XP',        '33264668000117', 'bank',                'active', 8,  1, 1, 0, now(), now(), now()),
    (14, '00795423', '00795423', 'Banco de Brasília S.A. - BRB',            'BRB',       '00000208000100', 'bank',                'active', 8,  1, 1, 1, now(), now(), now()),
    (15, '04902979', '04902979', 'Banco da Amazônia S.A. - BASA',           'BASA',      '04902979000144', 'bank',                'active', 24, 1, 1, 0, now(), now(), now()),
    (16, '71027866', '71027866', 'Banco Crefisa S.A.',                      'Crefisa',   '60850229000110', 'bank',                'active', 24, 1, 0, 0, now(), now(), now()),
    (17, '65303001', '65303001', 'Banco Rendimento S.A.',                   'Rendimento','68900810000138', 'bank',                'active', 8,  1, 1, 0, now(), now(), now()),
    (18, '92894922', '92894922', 'Banco Original S.A.',                     'Original',  '92894922000108', 'bank',                'active', 8,  1, 1, 0, now(), now(), now()),
    (19, '68900810', '68900810', 'Trio Instituição de Pagamento S.A.',      'Trio',      '12345678000195', 'payment_institution', 'active', 1,  1, 1, 1, now(), now(), now()),
    (20, '00360305', '00360305', 'Banco do Nordeste do Brasil S.A. - BNB',  'BNB',       '07237373000120', 'bank',                'active', 24, 1, 1, 0, now(), now(), now());
