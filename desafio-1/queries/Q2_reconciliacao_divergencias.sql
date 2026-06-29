-- =============================================================================
--  Q2 — Transações com divergência na reconciliação (|difference| > R$0,01)
--       nos últimos 30 dias, com dados de origem e destino
--
--  Estratégia de otimização:
--    1. idx_recon_mismatch_time: índice parcial WHERE event_type IN (mismatch, partial)
--       — cobre exatamente o filtro desta query, elimina linhas irrelevantes
--    2. idx_recon_difference: índice parcial WHERE ABS(difference) > 0.01
--       — alternativo quando o filtro por divergência é primário
--    3. JOIN com accounts via índice em id (PK): rápido e direto
--    4. Evita JOIN desnecessário com transactions ao reutilizar
--       transaction_id + transaction_time diretamente na reconciliation_events
--
--  Índice criado (ver init/timescaledb/01_schema.sql):
--    idx_recon_mismatch_time ON reconciliation_events (reconciled_at DESC)
--      WHERE event_type IN ('mismatch', 'partial')
--    idx_recon_difference ON reconciliation_events (ABS(difference) DESC, reconciled_at DESC)
--      WHERE ABS(difference) > 0.01
-- =============================================================================

SELECT
    re.id AS reconciliation_id,
    re.transaction_id,
    re.transaction_time,
    re.event_type,
    re.external_reference,
    re.amount_expected,
    re.amount_received,
    re.difference,
    re.reconciled_at,
    re.notes,
    -- dados da transação original
    t.type AS txn_type,
    t.status AS txn_status,
    t.source_institution,
    t.destination_institution,
    t.currency,
    -- conta de origem
    src.account_number AS source_account_number,
    src.holder_name AS source_holder_name,
    src.holder_document AS source_holder_doc,
    -- conta de destino
    dst.account_number AS destination_account_number,
    dst.holder_name AS destination_holder_name,
    dst.holder_document AS destination_holder_doc
FROM reconciliation_events re
-- JOIN na hypertable: usa (id, created_at) para pruning de chunks
INNER JOIN transactions t
        ON t.id         = re.transaction_id
       AND t.created_at = re.transaction_time
LEFT JOIN accounts src ON src.id = t.source_account_id
LEFT JOIN accounts dst ON dst.id = t.destination_account_id
WHERE re.reconciled_at >= NOW() - INTERVAL '30 days'
  AND re.event_type    IN ('mismatch', 'partial')
  AND ABS(re.difference) > 0.01
ORDER BY ABS(re.difference) DESC, re.reconciled_at DESC
LIMIT 500;

-- ---------------------------------------------------------------------------
--  Variante: agrupada por instituição para relatório gerencial
-- ---------------------------------------------------------------------------
/*
SELECT
    t.source_institution,
    t.type,
    COUNT(*) AS divergencias,
    SUM(ABS(re.difference)) AS total_divergencia_brl,
    AVG(ABS(re.difference)) AS media_divergencia_brl,
    MAX(ABS(re.difference)) AS max_divergencia_brl
FROM reconciliation_events re
INNER JOIN transactions t
        ON t.id = re.transaction_id
       AND t.created_at = re.transaction_time
WHERE re.reconciled_at >= NOW() - INTERVAL '30 days'
  AND ABS(re.difference) > 0.01
GROUP BY t.source_institution, t.type
ORDER BY total_divergencia_brl DESC;
*/

-- ---------------------------------------------------------------------------
--  EXPLAIN ANALYZE (executar separadamente)
-- ---------------------------------------------------------------------------
/*
EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT)
SELECT re.id, re.transaction_id, re.difference, t.type, t.source_institution
FROM reconciliation_events re
INNER JOIN transactions t ON t.id = re.transaction_id AND t.created_at = re.transaction_time
WHERE re.reconciled_at >= NOW() - INTERVAL '30 days'
  AND re.event_type IN ('mismatch', 'partial')
  AND ABS(re.difference) > 0.01
ORDER BY ABS(re.difference) DESC
LIMIT 500;
*/
