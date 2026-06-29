-- =============================================================================
--  Q3 — Top 20 instituições por volume transacionado nos últimos 90 days,
--       com média de tempo de liquidação e taxa de falha
--
--  Estratégia de otimização:
--    1. Continuous Aggregate cagg_txn_daily_settlement_latency pré-agrega
--       avg/stddev/min/max por institution + dia — evita varredura raw de 90 dias
--    2. P95 estimado via distribuição normal: P95 ≈ avg + 1.645 * stddev
--       (precisão ~5% para distribuições de latência — aceitável para SLA)
--    3. Para P95 exato: usar percentile_cont() no raw (versão alternativa abaixo)
--
--  Nota sobre timescaledb_toolkit:
--    Se a imagem disponibilizar `percentile_agg`, trocar avg+stddev por:
--      percentile_agg(latency) no CAGG + approx_percentile(0.95, rollup(...))
--
--  Índice utilizado:
--    idx_txn_source_institution_time ON transactions (source_institution, created_at DESC)
-- =============================================================================

-- ---------------------------------------------------------------------------
--  Versão otimizada: usa Continuous Aggregate
--  P95 estimado = avg + 1.645 * stddev  (aprox. normal)
-- ---------------------------------------------------------------------------
WITH institution_stats AS (
    SELECT
        source_institution,
        SUM(total_txn) AS total_transactions,
        SUM(settled_count) AS settled_transactions,
        SUM(failed_count) AS failed_transactions,
        SUM(reversed_count) AS reversed_transactions,
        -- Média ponderada de latência (avg diário × settled naquele dia)
        SUM(avg_latency_seconds * settled_count) / NULLIF(SUM(settled_count), 0) AS avg_latency_seconds,
        -- Estimativa de P95 via normal: avg + 1.645 * stddev
        SUM(avg_latency_seconds * settled_count) / NULLIF(SUM(settled_count), 0)
            + 1.645 * AVG(COALESCE(stddev_latency_seconds, 0)) AS p95_latency_est_seconds,
        AVG(COALESCE(stddev_latency_seconds, 0)) AS avg_stddev_seconds,
        MIN(min_latency_seconds) AS min_latency_seconds,
        MAX(max_latency_seconds) AS max_latency_seconds
    FROM cagg_txn_daily_settlement_latency
    WHERE bucket >= NOW() - INTERVAL '90 days'
    GROUP BY source_institution
)
SELECT
    source_institution,
    total_transactions,
    settled_transactions,
    failed_transactions,
    ROUND((failed_transactions::numeric / NULLIF(total_transactions, 0)) * 100, 2) AS failure_rate_pct,
    ROUND((settled_transactions::numeric / NULLIF(total_transactions, 0)) * 100, 2) AS success_rate_pct,
    ROUND(avg_latency_seconds::numeric / 60, 1) AS avg_settlement_minutes,
    ROUND(p95_latency_est_seconds::numeric / 60, 1) AS p95_est_settlement_minutes
FROM institution_stats
WHERE total_transactions > 0
ORDER BY total_transactions DESC
LIMIT 20;

-- ---------------------------------------------------------------------------
--  Versão com P95 exato via raw data (últimos 7 dias — não 90d por custo)
--  Usar quando precisão > 5% for necessária para relatórios regulatórios
-- ---------------------------------------------------------------------------
/*
SELECT
    source_institution,
    COUNT(*)                                    AS total_transactions,
    COUNT(*) FILTER (WHERE status = 'settled')  AS settled_transactions,
    COUNT(*) FILTER (WHERE status = 'failed')   AS failed_transactions,
    ROUND(
        COUNT(*) FILTER (WHERE status = 'failed')::numeric / NULLIF(COUNT(*), 0) * 100, 2
    )                                           AS failure_rate_pct,
    ROUND(
        percentile_cont(0.50) WITHIN GROUP (
            ORDER BY EXTRACT(EPOCH FROM (settled_at - created_at))
        ) FILTER (WHERE status = 'settled' AND settled_at IS NOT NULL)::numeric / 60
    , 1)                                        AS p50_settlement_minutes,
    ROUND(
        percentile_cont(0.95) WITHIN GROUP (
            ORDER BY EXTRACT(EPOCH FROM (settled_at - created_at))
        ) FILTER (WHERE status = 'settled' AND settled_at IS NOT NULL)::numeric / 60
    , 1)                                        AS p95_settlement_minutes,
    ROUND(
        percentile_cont(0.99) WITHIN GROUP (
            ORDER BY EXTRACT(EPOCH FROM (settled_at - created_at))
        ) FILTER (WHERE status = 'settled' AND settled_at IS NOT NULL)::numeric / 60
    , 1)                                        AS p99_settlement_minutes
FROM transactions
WHERE created_at >= NOW() - INTERVAL '7 days'
GROUP BY source_institution
ORDER BY total_transactions DESC
LIMIT 20;
*/

-- ---------------------------------------------------------------------------
--  EXPLAIN ANALYZE
-- ---------------------------------------------------------------------------
/*
-- CAGG (rápido — microsegundos):
EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT)
SELECT source_institution, SUM(total_txn), SUM(settled_count),
       SUM(avg_latency_seconds * settled_count) / NULLIF(SUM(settled_count), 0)
FROM cagg_txn_daily_settlement_latency
WHERE bucket >= NOW() - INTERVAL '90 days'
GROUP BY source_institution ORDER BY 2 DESC LIMIT 20;

-- Raw com percentile_cont (mais lento — scan nos últimos 7 dias):
EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT)
SELECT source_institution, COUNT(*),
       percentile_cont(0.95) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM (settled_at - created_at)))
           FILTER (WHERE status = 'settled' AND settled_at IS NOT NULL)
FROM transactions
WHERE created_at >= NOW() - INTERVAL '7 days'
GROUP BY source_institution ORDER BY 2 DESC LIMIT 20;
*/
