-- =============================================================================
--  ClickHouse — Schema analítico
--  Desafio 1, Parte C
--
--  Banco de dados: trio_analytics
--
--  Tabelas principais:
--    transactions          → ReplacingMergeTree — tabela principal de analytics
--    institutions          → ReplacingMergeTree — espelho do legado PostgreSQL
--    accounts              → ReplacingMergeTree — espelho do TimescaleDB
--    reconciliation_events → ReplacingMergeTree — eventos de conciliação
--
--  Materialized Views:
--    mv_daily_institution_summary → resumo diário por instituição/tipo (AggregatingMergeTree)
--    mv_transaction_funnel        → funil de status com tempo médio por estágio
--
--  Dictionary:
--    dict_institutions → lookup O(1) institution_code → detalhes (carregado em RAM)
--
--  Nota: este arquivo contém o DDL puro para referência.
--  O script de inicialização Docker está em init/clickhouse/00_init.sql.
-- =============================================================================

CREATE DATABASE IF NOT EXISTS trio_analytics;

-- ---------------------------------------------------------------------------
--  institutions
--  Espelho do legado PostgreSQL. Atualizado pelo pipeline CDC.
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
--  accounts
--  Espelho do TimescaleDB transacional.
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
--  transactions — tabela principal de analytics
--
--  ENGINE: ReplacingMergeTree(_updated_at)
--    Transações mudam de status (pending → settled/failed/reversed).
--    Debezium publica UPDATEs como novos registros (append-only).
--    A engine mantém apenas a versão mais recente por (id, created_at)
--    após o background merge. Para leituras consistentes: SELECT ... FINAL.
--
--  PARTITION BY: toYYYYMM(created_at)
--    Partições mensais alinham com ciclos de relatório.
--    ~833K rows/partição com 10M rows/ano — tamanho saudável.
--
--  ORDER BY: (source_institution, type, created_at, id)
--    source_institution primeiro: 80% das queries filtram por instituição.
--    type segundo: filtros por tipo de pagamento.
--    created_at: séries temporais — leituras sequenciais no disco.
--    id: desambiguação para unicidade no ReplacingMergeTree.
--
--  CODECs:
--    CODEC(Delta, ZSTD(3)) em amounts e timestamps: Delta + ZSTD comprime
--    ~10x melhor para dados temporalmente correlacionados.
--    Gorilla descartado: não aceita Decimal no ClickHouse 24.3.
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
--  reconciliation_events
--  Espelho dos eventos de conciliação do TimescaleDB.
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
--  MATERIALIZED VIEW 1: Resumo diário por instituição e tipo
--
--  AggregatingMergeTree + State functions: permite merge incremental eficiente.
--  Queries usam funções com sufixo Merge (ex: countMerge, sumMerge, quantileMerge).
-- ===========================================================================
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
TO trio_analytics.mv_daily_institution_summary AS
SELECT
    toDate(created_at)           AS date,
    source_institution           AS institution,
    type,
    countState()                 AS txn_count,
    sumState(amount)             AS total_amount,
    avgState(amount)             AS avg_amount,
    quantileState(0.95)(amount)  AS p95_amount
FROM trio_analytics.transactions
GROUP BY date, institution, type;

-- ===========================================================================
--  MATERIALIZED VIEW 2: Funil de status (pending → settled/failed/reversed)
-- ===========================================================================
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
TO trio_analytics.mv_transaction_funnel AS
SELECT
    toDate(created_at)                                                  AS date,
    type,
    countStateIf(status = 'pending')                                    AS pending_count,
    countStateIf(status = 'settled')                                    AS settled_count,
    countStateIf(status = 'failed')                                     AS failed_count,
    countStateIf(status = 'reversed')                                   AS reversed_count,
    avgStateIf(
        toFloat64(dateDiff('second', created_at, settled_at)),
        status = 'settled' AND settled_at IS NOT NULL
    )                                                                   AS avg_settlement_seconds
FROM trio_analytics.transactions
GROUP BY date, type;

-- ===========================================================================
--  DICTIONARY: dict_institutions
--
--  Lookup O(1) institution_code → detalhes da instituição.
--  Carregado em memória, atualizado automaticamente a cada 5-10 min.
--
--  Por que Dictionary ao invés de JOIN?
--    - JOIN carrega a tabela de lookup a cada query (I/O + CPU)
--    - Dictionary é carregado em RAM uma vez e consultado com hash lookup
--    - Para dados de referência estáveis (< 100K linhas), ganho é ~10-100x
--    - Com LIFETIME, atualização sem impacto nas queries em andamento
-- ===========================================================================
CREATE DICTIONARY IF NOT EXISTS trio_analytics.dict_institutions
(
    institution_code        String,
    name                    String,
    short_name              String,
    institution_type        String,
    status                  String,
    settlement_window_hours Int16,
    supports_pix            UInt8,
    supports_ted            UInt8
)
PRIMARY KEY institution_code
SOURCE(CLICKHOUSE(
    TABLE    'institutions'
    DB       'trio_analytics'
    USER     'trio'
    PASSWORD 'trio2024'
))
LAYOUT(HASHED())
LIFETIME(MIN 300 MAX 600);
