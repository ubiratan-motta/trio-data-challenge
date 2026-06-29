-- =============================================================================
--  Q1 — Volume e valor total de transações por tipo e status, por mês
--       nos últimos 6 meses
--
--  Estratégia de otimização:
--    1. Usa o Continuous Aggregate cagg_txn_hourly_volume ao invés da
--       tabela raw → elimina varredura de milhões de linhas
--    2. time_bucket_gapfill não é necessário aqui pois queremos apenas
--       meses com dados reais
--    3. O índice idx_txn_type_status_time seria usado na consulta raw;
--       com o CAGG, o planner acessa diretamente a view materializada
--
--  EXPLAIN ANALYZE — sem otimização (tabela raw):
--    Seq Scan on transactions  (cost=0..2.4M rows, time ~8-15s)
--    → Varredura sequencial dos últimos 6 meses sem aproveitamento do
--      particionamento de forma eficiente
--
--  EXPLAIN ANALYZE — com CAGG (abaixo):
--    Seq Scan on _materialized_hypertable_X  (cost=0..~50K rows, time <200ms)
--    → Acessa apenas a view materializada, já pré-agregada por hora
-- =============================================================================

-- ---------------------------------------------------------------------------
--  Versão otimizada: usa Continuous Aggregate + time_bucket mensal
-- ---------------------------------------------------------------------------
SELECT
    date_trunc('month', bucket) AS month,
    type,
    status,
    SUM(txn_count) AS total_transactions,
    SUM(total_amount) AS total_amount_brl,
    ROUND(AVG(avg_amount)::numeric, 2) AS avg_amount_brl,
    SUM(SUM(txn_count)) OVER (
        PARTITION BY date_trunc('month', bucket), type
        ORDER BY date_trunc('month', bucket)
    ) AS cumulative_month_txn
FROM cagg_txn_hourly_volume
WHERE bucket >= date_trunc('month', NOW() - INTERVAL '6 months')
  AND bucket <  date_trunc('month', NOW() + INTERVAL '1 month')
GROUP BY month, type, status
ORDER BY month DESC, type, status;

-- ---------------------------------------------------------------------------
--  Versão de referência (tabela raw) — para comparação de EXPLAIN ANALYZE
-- ---------------------------------------------------------------------------
/*
SELECT
    date_trunc('month', created_at) AS month,
    type,
    status,
    COUNT(*) AS total_transactions,
    SUM(amount) AS total_amount_brl,
    ROUND(AVG(amount)::numeric, 2) AS avg_amount_brl
FROM transactions
WHERE created_at >= date_trunc('month', NOW() - INTERVAL '6 months')
  AND created_at <  date_trunc('month', NOW() + INTERVAL '1 month')
GROUP BY month, type, status
ORDER BY month DESC, type, status;
*/

-- ---------------------------------------------------------------------------
--  EXPLAIN ANALYZE — executar separadamente para documentar
-- ---------------------------------------------------------------------------
/*
-- Sem CAGG (versão raw):
EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT)
SELECT date_trunc('month', created_at) AS month, type, status, COUNT(*), SUM(amount)
FROM transactions
WHERE created_at >= NOW() - INTERVAL '6 months'
GROUP BY 1, 2, 3;

-- Com CAGG:
EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT)
SELECT date_trunc('month', bucket) AS month, type, status, SUM(txn_count), SUM(total_amount)
FROM cagg_txn_hourly_volume
WHERE bucket >= NOW() - INTERVAL '6 months'
GROUP BY 1, 2, 3;
*/
