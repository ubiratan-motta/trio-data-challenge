-- =============================================================================
--  Q6/Q7 — Queries no PostgreSQL Legado (Desafio 1, Parte B)
--
--  Query 1: Relatório de contas ativas por instituição com agregações
--  Query 2: Configurações vigentes de instituições com JOIN em múltiplas tabelas
-- =============================================================================

-- ---------------------------------------------------------------------------
--  QUERY 1: Contas ativas por instituição — relatório gerencial
--
--  Sem otimização: Seq Scan em accounts (100K rows) + Sort para GROUP BY
--  Com otimização: Index Scan em idx_accounts_institution + aggregate
--
--  Índices relevantes:
--    idx_accounts_institution ON accounts (institution_id, status)
--    idx_accounts_status      ON accounts (status) WHERE status = 'active'
-- ---------------------------------------------------------------------------
SELECT
    i.institution_code,
    i.name                                          AS institution_name,
    i.institution_type,
    i.status                                        AS institution_status,
    -- Distribuição por tipo de conta
    COUNT(a.id)                                     AS total_accounts,
    COUNT(a.id) FILTER (WHERE a.status = 'active')  AS active_accounts,
    COUNT(a.id) FILTER (WHERE a.status = 'blocked') AS blocked_accounts,
    COUNT(a.id) FILTER (WHERE a.status = 'closed')  AS closed_accounts,
    -- Distribuição por tipo de produto
    COUNT(a.id) FILTER (WHERE a.account_type = 'checking') AS checking_accounts,
    COUNT(a.id) FILTER (WHERE a.account_type = 'savings')  AS savings_accounts,
    COUNT(a.id) FILTER (WHERE a.account_type = 'payment')  AS payment_accounts,
    -- Limites configurados
    AVG(a.daily_limit)                              AS avg_daily_limit_brl,
    MAX(a.daily_limit)                              AS max_daily_limit_brl,
    SUM(a.daily_limit)
        FILTER (WHERE a.status = 'active')          AS total_active_daily_exposure_brl,
    -- Contas com chave Pix ativas
    COUNT(a.id) FILTER (WHERE a.pix_key IS NOT NULL AND a.status = 'active') AS accounts_with_pix_key,
    -- Contagem de usuários únicos
    COUNT(DISTINCT a.user_id)                       AS unique_holders,
    MIN(a.opened_at)                                AS oldest_account_date,
    MAX(a.opened_at)                                AS newest_account_date
FROM institutions i
LEFT JOIN accounts a ON a.institution_id = i.id
WHERE i.status = 'active'
GROUP BY i.id, i.institution_code, i.name, i.institution_type, i.status
ORDER BY total_accounts DESC, i.name;

-- EXPLAIN ANALYZE
/*
EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT)
SELECT i.institution_code, i.name, COUNT(a.id), COUNT(a.id) FILTER (WHERE a.status = 'active')
FROM institutions i
LEFT JOIN accounts a ON a.institution_id = i.id
WHERE i.status = 'active'
GROUP BY i.id, i.institution_code, i.name
ORDER BY 3 DESC;
*/

-- ---------------------------------------------------------------------------
--  QUERY 2: Configurações vigentes por instituição (JOIN em múltiplas tabelas)
--
--  Retorna os parâmetros ativos com o perfil de cada instituição e
--  dados dos usuários com maior exposição (contas com maiores limites).
--
--  Sem otimização: Nested Loop + Seq Scans em institution_parameters
--  Com otimização: Index Scan em idx_inst_params_lookup (partial index
--    filtra automaticamente registros expirados — effective_until IS NULL)
--
--  Índice relevante:
--    idx_inst_params_lookup ON institution_parameters
--      (institution_id, parameter_key, effective_from DESC)
--      WHERE effective_until IS NULL OR effective_until > NOW()
-- ---------------------------------------------------------------------------
SELECT
    i.institution_code,
    i.name                                          AS institution_name,
    i.institution_type,
    i.settlement_window_hours,
    i.supports_pix,
    i.supports_ted,
    -- Parâmetros vigentes agregados como JSONB
    jsonb_object_agg(
        ip.parameter_key,
        CASE
            WHEN ip.is_sensitive THEN '***'::text
            ELSE ip.parameter_value
        END
        ORDER BY ip.parameter_key
    )                                               AS config_params,
    COUNT(ip.id)                                    AS total_params,
    COUNT(ip.id) FILTER (WHERE ip.is_sensitive)     AS sensitive_params,
    -- Conta ativa com maior limite (maior exposição financeira)
    (
        SELECT u.full_name
        FROM accounts a2
        JOIN users u ON u.id = a2.user_id
        WHERE a2.institution_id = i.id
          AND a2.status = 'active'
        ORDER BY a2.daily_limit DESC
        LIMIT 1
    )                                               AS highest_limit_holder,
    (
        SELECT a2.daily_limit
        FROM accounts a2
        WHERE a2.institution_id = i.id
          AND a2.status = 'active'
        ORDER BY a2.daily_limit DESC
        LIMIT 1
    )                                               AS highest_daily_limit_brl
FROM institutions i
LEFT JOIN institution_parameters ip
       ON ip.institution_id = i.id
      AND (ip.effective_until IS NULL OR ip.effective_until > NOW())
WHERE i.status = 'active'
GROUP BY i.id, i.institution_code, i.name, i.institution_type,
         i.settlement_window_hours, i.supports_pix, i.supports_ted
ORDER BY i.name;

-- EXPLAIN ANALYZE
/*
EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT)
SELECT i.institution_code, i.name,
       jsonb_object_agg(ip.parameter_key, ip.parameter_value ORDER BY ip.parameter_key)
FROM institutions i
LEFT JOIN institution_parameters ip
       ON ip.institution_id = i.id
      AND (ip.effective_until IS NULL OR ip.effective_until > NOW())
WHERE i.status = 'active'
GROUP BY i.id, i.institution_code, i.name
ORDER BY i.name;
*/
