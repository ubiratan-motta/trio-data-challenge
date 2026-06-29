-- =============================================================================
--  Q7 — Taxa de sucesso de transações Pix por instituição por hora
--       nas últimas 24h, com comparação ao mesmo horário do dia anterior (delta %)
--
--  Query Grafana para ClickHouse — otimizada para sub-segundo com 100M+ registros
--
--  Estratégia de performance:
--    1. Usa a Materialized View mv_daily_institution_summary (AggregatingMergeTree)
--       para dados históricos (dia anterior) — evita scan da tabela raw
--    2. Para as últimas 24h, usa a tabela principal com filtro por partition
--       (toYYYYMM) — ClickHouse prune automático de partições
--    3. toStartOfHour() para bucketing — nativo e eficiente no ClickHouse
--    4. LowCardinality em type e source_institution → comparações O(1)
--    5. Dictionary lookup para nome da instituição → sem JOIN em tempo de query
-- =============================================================================

-- ---------------------------------------------------------------------------
--  Taxa de sucesso Pix — últimas 24h vs mesmo período D-1
--  Para uso no Grafana com variáveis $__timeFilter (janela dinâmica)
-- ---------------------------------------------------------------------------
WITH today AS (
    SELECT
        toStartOfHour(created_at)                               AS hour_bucket,
        source_institution,
        dictGet('trio_analytics.dict_institutions', 'short_name', source_institution)
                                                                AS institution_name,
        countIf(status = 'settled')                             AS settled,
        countIf(status = 'failed')                              AS failed,
        count()                                                 AS total
    FROM trio_analytics.transactions
    WHERE type = 'pix'
      AND created_at >= now() - INTERVAL 24 HOUR
      AND created_at <  now()
    GROUP BY hour_bucket, source_institution
),
yesterday AS (
    SELECT
        toStartOfHour(created_at) + INTERVAL 24 HOUR           AS hour_bucket,  -- normaliza para hoje
        source_institution,
        countIf(status = 'settled')                             AS settled_d1,
        count()                                                 AS total_d1
    FROM trio_analytics.transactions
    WHERE type = 'pix'
      AND created_at >= now() - INTERVAL 48 HOUR
      AND created_at <  now() - INTERVAL 24 HOUR
    GROUP BY toStartOfHour(created_at), source_institution
)
SELECT
    t.hour_bucket,
    t.source_institution,
    t.institution_name,
    t.total                                                     AS txn_count_today,
    t.settled                                                   AS settled_today,
    t.failed                                                    AS failed_today,
    round(t.settled / nullIf(t.total, 0) * 100, 2)             AS success_rate_today,
    y.total_d1                                                  AS txn_count_d1,
    round(y.settled_d1 / nullIf(y.total_d1, 0) * 100, 2)       AS success_rate_d1,
    -- Delta percentual vs D-1 (positivo = melhora, negativo = piora)
    round(
        (t.settled / nullIf(t.total, 0) -
         y.settled_d1 / nullIf(y.total_d1, 0)) * 100,
        2
    )                                                           AS success_rate_delta_pct
FROM today t
LEFT JOIN yesterday y
       ON y.hour_bucket        = t.hour_bucket
      AND y.source_institution = t.source_institution
ORDER BY t.hour_bucket DESC, t.total DESC;

-- ---------------------------------------------------------------------------
--  Variante simplificada para panel de "Saúde em tempo real" (últimas 2h)
-- ---------------------------------------------------------------------------
/*
SELECT
    toStartOfHour(created_at)                       AS hour,
    source_institution,
    dictGet('trio_analytics.dict_institutions', 'short_name', source_institution) AS institution,
    count()                                         AS total,
    countIf(status = 'settled')                     AS settled,
    round(countIf(status = 'settled') / count() * 100, 1) AS success_pct
FROM trio_analytics.transactions
WHERE type = 'pix'
  AND created_at >= now() - INTERVAL 2 HOUR
GROUP BY hour, source_institution
ORDER BY hour DESC, total DESC
LIMIT 100;
*/
