-- =============================================================================
--  Q5 — Série temporal contínua com time_bucket_gapfill
--       Volume transacional por hora nas últimas 48h, preenchendo lacunas
--
--  Funções específicas do TimescaleDB utilizadas:
--    • time_bucket('1 hour', created_at)      → agrupa por hora
--    • time_bucket_gapfill(...)               → preenche horas sem dados (lacunas)
--    • locf(SUM(amount))                      → Last Observation Carried Forward
--                                                (para métricas cumulativas)
--    • interpolate(SUM(txn_count))            → interpolação linear entre pontos
--                                                (para métricas de fluxo)
--
--  Quando usar cada função de preenchimento:
--    • locf()       → métricas de estado/nível (ex: saldo atual, posição aberta)
--    • interpolate() → métricas de fluxo/contagem (ex: volume, taxa de transações)
--    • NULL (default) → quando lacuna é semanticamente "sem dado" (ex: falhas)
--
--  Caso de uso: dashboard Grafana com série temporal contínua evita
--  "buracos" no gráfico quando há períodos de baixo volume (madrugada).
-- =============================================================================

SELECT
    time_bucket_gapfill('1 hour', created_at) AS bucket,
    type,
    -- Preenchimento por interpolação linear (faz sentido para fluxo de transações)
    COALESCE(COUNT(*), interpolate(COUNT(*))) AS txn_count,
    -- Preenchimento por LOCF (último valor conhecido para o total acumulado)
    COALESCE(SUM(amount), locf(SUM(amount))) AS total_amount_brl,
    -- Sem preenchimento: NULL indica explicitamente "sem dado" para falhas
    COUNT(*) FILTER (WHERE status = 'failed') AS failed_count,
    COUNT(*) FILTER (WHERE status = 'settled') AS settled_count,
    -- Taxa de sucesso (NULL nas horas sem dados é intencional para falhas)
    ROUND(
        COUNT(*) FILTER (WHERE status = 'settled')::numeric /
        NULLIF(COUNT(*), 0) * 100, 2
    ) AS success_rate_pct
FROM transactions
WHERE created_at >= NOW() - INTERVAL '48 hours'
  AND created_at <  NOW()
GROUP BY bucket, type
ORDER BY bucket DESC, type;

-- ---------------------------------------------------------------------------
--  Variante: série para todas as últimas 48h SEM separar por tipo
--  Melhor para gráfico de volume agregado no Grafana
-- ---------------------------------------------------------------------------
/*
SELECT
    time_bucket_gapfill('1 hour', created_at)   AS bucket,
    COALESCE(COUNT(*), interpolate(COUNT(*))) AS total_txn,
    COALESCE(SUM(amount), locf(SUM(amount))) AS total_amount_brl,
    COALESCE(COUNT(*) FILTER (WHERE status = 'settled'), 0) AS settled_count,
    COALESCE(COUNT(*) FILTER (WHERE status = 'failed'), 0) AS failed_count
FROM transactions
WHERE created_at >= NOW() - INTERVAL '48 hours'
  AND created_at <  NOW()
GROUP BY bucket
ORDER BY bucket DESC;
*/

-- ---------------------------------------------------------------------------
--  Variante com start/finish explícitos (recomendado para gapfill)
--  O gapfill precisa saber os limites do intervalo para criar os buckets vazios
-- ---------------------------------------------------------------------------
/*
SELECT
    time_bucket_gapfill(
        '1 hour',
        created_at,
        start  => NOW() - INTERVAL '48 hours',
        finish => NOW()
    ) AS bucket,
    COALESCE(COUNT(*), interpolate(COUNT(*))) AS txn_count,
    COALESCE(SUM(amount), locf(SUM(amount))) AS total_amount_brl
FROM transactions
WHERE created_at >= NOW() - INTERVAL '48 hours'
  AND created_at <  NOW()
GROUP BY bucket
ORDER BY bucket;
*/
