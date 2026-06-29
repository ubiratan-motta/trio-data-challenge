-- =============================================================================
--  Q4 — Detecção de possíveis transações duplicadas
--       (mesmo valor, mesma origem, mesmo destino, janela de 5 minutos)
--
--  Padrão comum em prevenção a fraudes e double-spend detection.
--
--  Estratégia:
--    1. Window function LAG() com PARTITION BY (source_institution,
--       destination_institution, amount) — evita self-JOIN custoso
--    2. Filtro temporal restrito (ex: últimas 24h, ajustável) — fundamental
--       para o planner usar o índice idx_txn_dedup + pruning de chunks
--    3. O índice idx_txn_dedup cobre exatamente a combinação usada no
--       PARTITION BY, eliminando sort adicional
--
--  Por que LAG() em vez de self-JOIN:
--    - Self-JOIN com janela de 5min exigiria operação O(n²) no pior caso
--    - LAG() é O(n log n) com ordenação prévia
--    - Com o índice por (source_institution, destination_institution, amount, created_at),
--      o planner executa um Index Scan com pre-sorted data, sem sort adicional
--
--  Índice criado:
--    idx_txn_dedup ON transactions (source_institution, destination_institution, amount, created_at DESC)
--      WHERE status NOT IN ('failed')
-- =============================================================================

WITH ordered_transactions AS (
    SELECT
        id,
        external_id,
        source_institution,
        destination_institution,
        amount,
        type,
        status,
        created_at,
        -- timestamp da transação anterior com mesma origem/destino/valor
        LAG(created_at) OVER (
            PARTITION BY source_institution, destination_institution, amount
            ORDER BY created_at
        ) AS prev_created_at,
        LAG(id) OVER (
            PARTITION BY source_institution, destination_institution, amount
            ORDER BY created_at
        ) AS prev_transaction_id,
        LAG(external_id) OVER (
            PARTITION BY source_institution, destination_institution, amount
            ORDER BY created_at
        ) AS prev_external_id
    FROM transactions
    WHERE created_at >= NOW() - INTERVAL '24 hours'  -- janela de análise
      AND status NOT IN ('failed')                   -- falhas não são duplicatas
)
SELECT
    id AS transaction_id,
    external_id,
    prev_transaction_id,
    prev_external_id,
    source_institution,
    destination_institution,
    amount,
    type,
    status,
    created_at,
    prev_created_at,
    EXTRACT(EPOCH FROM (created_at - prev_created_at))
        AS seconds_since_previous,
    CASE
        WHEN EXTRACT(EPOCH FROM (created_at - prev_created_at)) <= 60  THEN 'HIGH'
        WHEN EXTRACT(EPOCH FROM (created_at - prev_created_at)) <= 180 THEN 'MEDIUM'
        ELSE 'LOW'
    END AS duplicate_risk
FROM ordered_transactions
WHERE prev_created_at IS NOT NULL
  -- janela de 5 minutos (300 segundos)
  AND EXTRACT(EPOCH FROM (created_at - prev_created_at)) BETWEEN 0 AND 300
ORDER BY seconds_since_previous ASC, amount DESC;

-- ---------------------------------------------------------------------------
--  Versão agregada: contagem de suspeitos por instituição (para alerta)
-- ---------------------------------------------------------------------------
/*
WITH ordered_transactions AS (
    SELECT
        id, source_institution, destination_institution, amount, status, created_at,
        LAG(created_at) OVER (
            PARTITION BY source_institution, destination_institution, amount
            ORDER BY created_at
        ) AS prev_created_at
    FROM transactions
    WHERE created_at >= NOW() - INTERVAL '24 hours'
      AND status NOT IN ('failed')
)
SELECT
    source_institution,
    COUNT(*)                                    AS suspected_duplicates,
    SUM(amount)                                 AS total_amount_at_risk_brl,
    MAX(amount)                                 AS max_single_amount_brl
FROM ordered_transactions
WHERE prev_created_at IS NOT NULL
  AND EXTRACT(EPOCH FROM (created_at - prev_created_at)) <= 300
GROUP BY source_institution
ORDER BY suspected_duplicates DESC;
*/

-- ---------------------------------------------------------------------------
--  EXPLAIN ANALYZE
-- ---------------------------------------------------------------------------
/*
EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT)
WITH ordered AS (
    SELECT id, source_institution, destination_institution, amount, status, created_at,
           LAG(created_at) OVER (
               PARTITION BY source_institution, destination_institution, amount
               ORDER BY created_at
           ) AS prev_created_at
    FROM transactions
    WHERE created_at >= NOW() - INTERVAL '24 hours'
      AND status NOT IN ('failed')
)
SELECT * FROM ordered
WHERE prev_created_at IS NOT NULL
  AND EXTRACT(EPOCH FROM (created_at - prev_created_at)) <= 300;
*/
