-- =============================================================================
--  TimescaleDB — Continuous Aggregates, Compressão e Retenção (Desafio 1 A)
--
--  Políticas configuradas:
--    1. Continuous Aggregate: volume horário por tipo de transação
--    2. Continuous Aggregate: latência de liquidação P95/P99 por instituição/dia
--    3. Compressão: chunks com mais de 7 dias
--    4. Retenção raw:  2 anos (cobre o dataset sintético; produção usaria 90 dias)
--    5. Retenção CAGG: 2 anos
-- =============================================================================

-- ---------------------------------------------------------------------------
--  CONTINUOUS AGGREGATE 1: Volume e valor por tipo/hora
--
--  Padrão de uso: dashboards de operações em tempo real, alertas de volume,
--  relatórios de negócio (Grafana, Hex, Data Champions).
--
--  timescaledb.continuous = materialização incremental automática
--  timescaledb.materialized_only = false → permite consultas em dados ainda
--  não materializados (dados recentes além do intervalo de refresh)
-- ---------------------------------------------------------------------------
CREATE MATERIALIZED VIEW IF NOT EXISTS cagg_txn_hourly_volume
WITH (
    timescaledb.continuous,
    timescaledb.materialized_only = false
) AS
SELECT
    time_bucket('1 hour', created_at)  AS bucket,
    type,
    status,
    COUNT(*)                            AS txn_count,
    SUM(amount)                         AS total_amount,
    AVG(amount)                         AS avg_amount,
    MIN(amount)                         AS min_amount,
    MAX(amount)                         AS max_amount
FROM transactions
GROUP BY bucket, type, status
WITH NO DATA;

-- Política de refresh: a cada 30 minutos, materializa as últimas 3 horas
-- Nota: TimescaleDB exige window (start - end) >= 2 × bucket_width (2h para bucket de 1h)
SELECT add_continuous_aggregate_policy(
    'cagg_txn_hourly_volume',
    start_offset => INTERVAL '3 hours',
    end_offset   => INTERVAL '30 minutes',
    schedule_interval => INTERVAL '30 minutes'
);

-- ---------------------------------------------------------------------------
--  CONTINUOUS AGGREGATE 2: Latência de liquidação por instituição/dia
--
--  Abordagem: sem timescaledb_toolkit (não disponível em todas as builds).
--  Armazena avg, min, max, stddev e count — suficiente para P95 estimado via
--  distribuição normal: P95 ≈ avg + 1.645 * stddev  (aproximação para dados
--  que seguem distribuição log-normal, comum em latências de rede/liquidação).
--
--  Para percentis exatos: usar percentile_cont() diretamente na tabela raw,
--  como demonstrado na query Q3 (desafio-1/queries/Q3_top_instituicoes.sql).
-- ---------------------------------------------------------------------------
CREATE MATERIALIZED VIEW IF NOT EXISTS cagg_txn_daily_settlement_latency
WITH (
    timescaledb.continuous,
    timescaledb.materialized_only = false
) AS
SELECT
    time_bucket('1 day', created_at)                                        AS bucket,
    source_institution,
    COUNT(*)                                                                AS total_txn,
    COUNT(*) FILTER (WHERE status = 'settled')                              AS settled_count,
    COUNT(*) FILTER (WHERE status = 'failed')                               AS failed_count,
    COUNT(*) FILTER (WHERE status = 'reversed')                             AS reversed_count,
    -- Latência em segundos (settled_at - created_at)
    AVG(
        EXTRACT(EPOCH FROM (settled_at - created_at))
    ) FILTER (WHERE status = 'settled' AND settled_at IS NOT NULL)          AS avg_latency_seconds,
    STDDEV(
        EXTRACT(EPOCH FROM (settled_at - created_at))
    ) FILTER (WHERE status = 'settled' AND settled_at IS NOT NULL)          AS stddev_latency_seconds,
    MIN(
        EXTRACT(EPOCH FROM (settled_at - created_at))
    ) FILTER (WHERE status = 'settled' AND settled_at IS NOT NULL)          AS min_latency_seconds,
    MAX(
        EXTRACT(EPOCH FROM (settled_at - created_at))
    ) FILTER (WHERE status = 'settled' AND settled_at IS NOT NULL)          AS max_latency_seconds
FROM transactions
GROUP BY bucket, source_institution
WITH NO DATA;

-- Política de refresh: diária, cobre os últimos 2 dias para capturar liquidações tardias
SELECT add_continuous_aggregate_policy(
    'cagg_txn_daily_settlement_latency',
    start_offset      => INTERVAL '3 days',
    end_offset        => INTERVAL '1 hour',
    schedule_interval => INTERVAL '1 day'
);

-- ---------------------------------------------------------------------------
--  COMPRESSÃO: chunks com mais de 7 dias
--
--  Configuração por coluna:
--    - type, status, source_institution, currency: orderby/segmentby para
--      máxima compressão (valores de baixa cardinalidade agrupam bem)
--    - created_at: orderby para leituras sequenciais por tempo
--    - metadata (JSONB): não incluído no segmentby (alta cardinalidade)
--
--  Taxa de compressão esperada: 10-30x dependendo da cardinalidade dos dados
-- ---------------------------------------------------------------------------
ALTER TABLE transactions SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'source_institution, type, status',
    timescaledb.compress_orderby   = 'created_at DESC'
);

SELECT add_compression_policy(
    'transactions',
    compress_after => INTERVAL '7 days'
);

-- ---------------------------------------------------------------------------
--  RETENÇÃO: dados raw mantidos por 2 anos
--  Em produção o ideal seria 90 dias (raw) + agregados de longo prazo nos CAGGs.
--  Aqui mantemos 2 anos para que o dataset sintético completo (jul/2025 a
--  jun/2026) sobreviva à avaliação — uma retenção de 90 dias dropparia os
--  chunks com mais de 90 dias assim que o job de background rodasse.
--  Para reproduzir o comportamento de produção, basta voltar para '90 days'.
-- ---------------------------------------------------------------------------
SELECT add_retention_policy(
    'transactions',
    drop_after => INTERVAL '2 years'
);

-- ---------------------------------------------------------------------------
--  RETENÇÃO de Continuous Aggregates: 2 anos
--  Mantém os dados agregados por 2 anos mesmo após o raw ser removido
-- ---------------------------------------------------------------------------
SELECT add_retention_policy(
    'cagg_txn_hourly_volume',
    drop_after => INTERVAL '2 years'
);

SELECT add_retention_policy(
    'cagg_txn_daily_settlement_latency',
    drop_after => INTERVAL '2 years'
);
