# Runbook — Storage crítico no TimescaleDB

**Cenário:** storage em 92% no Timescale Cloud

---

## O que está acontecendo

92% de storage é sinal de alerta real: com crescimento orgânico, pode chegar a 100% em menos de 48h. Quando isso acontece, inserções de transações começam a falhar e chunks em andamento podem ser corrompidos.

**Objetivo:** liberar espaço removendo chunks antigos sem downtime e sem perder dados agregados nos Continuous Aggregates.

---

## Validações antes de fazer qualquer coisa

### 1. Confirmar o alarme e avaliar urgência

```sql
-- Verificar utilização atual de storage
SELECT
    hypertable_name,
    pg_size_pretty(total_bytes)         AS total_size,
    pg_size_pretty(table_bytes)         AS table_size,
    pg_size_pretty(index_bytes)         AS index_size,
    pg_size_pretty(toast_bytes)         AS toast_size,
    pg_size_pretty(
        total_bytes - table_bytes - index_bytes
    )                                   AS other_bytes
FROM hypertable_detailed_size('transactions');
```

```sql
-- Top chunks por tamanho
SELECT
    chunk_schema,
    chunk_name,
    pg_size_pretty(total_bytes)         AS size,
    range_start,
    range_end,
    is_compressed,
    before_compression_total_bytes,
    after_compression_total_bytes,
    ROUND(
        (1 - after_compression_total_bytes::numeric /
         NULLIF(before_compression_total_bytes, 0)) * 100, 1
    )                                   AS compression_ratio_pct
FROM chunks_detailed_size('transactions')
ORDER BY total_bytes DESC
LIMIT 20;
```

```sql
-- Tamanho dos Continuous Aggregates (não podem ser dropados)
SELECT
    view_name,
    pg_size_pretty(total_bytes)         AS cagg_size,
    materialization_hypertable_name
FROM timescaledb_information.continuous_aggregates ca
JOIN hypertable_detailed_size(ca.materialization_hypertable_name) ON true;
```

### 2. Validar que os Continuous Aggregates estão atualizados

```sql
-- CRÍTICO: garantir que os CAGGs cobrem os dados ANTES de deletar chunks
SELECT
    view_name,
    completed_threshold,
    invalidation_threshold,
    -- Deve ser NULL ou data futura para chunks que vamos deletar
    CASE
        WHEN completed_threshold IS NULL THEN 'NAO MATERIALIZADO'
        WHEN completed_threshold < NOW() - INTERVAL '6 months' THEN 'OK — cobre 6+ meses'
        ELSE 'VERIFICAR — threshold em ' || completed_threshold::text
    END                                 AS status
FROM timescaledb_information.continuous_aggregates
WHERE materialization_hypertable_name IS NOT NULL;
```

> ⛔ **PARE AQUI** se o `completed_threshold` de qualquer CAGG for mais recente que o período a ser deletado. Forçar um refresh antes de prosseguir.

### 3. Forçar refresh dos CAGGs se necessário

```sql
-- Forçar materialização até hoje (pode levar vários minutos)
CALL refresh_continuous_aggregate(
    'cagg_txn_hourly_volume',
    NOW() - INTERVAL '7 months',
    NOW()
);

CALL refresh_continuous_aggregate(
    'cagg_txn_daily_settlement_latency',
    NOW() - INTERVAL '7 months',
    NOW()
);
```

### 4. Checkpoint: confirmar contagem antes da operação

```sql
-- Salvar contagens para comparação pós-operação
SELECT
    'transactions_raw'                  AS metric,
    COUNT(*)                            AS value
FROM transactions
WHERE created_at < NOW() - INTERVAL '6 months'

UNION ALL

SELECT 'cagg_hourly_rows', COUNT(*)
FROM cagg_txn_hourly_volume
WHERE bucket < NOW() - INTERVAL '6 months'

UNION ALL

SELECT 'cagg_daily_latency_rows', COUNT(*)
FROM cagg_txn_daily_settlement_latency
WHERE bucket < NOW() - INTERVAL '6 months';
```

---

## Execução (Passo a Passo)

### Passo 1 — Identificar chunks elegíveis para remoção

```sql
SELECT
    chunk_schema || '.' || chunk_name   AS chunk_full_name,
    range_start,
    range_end,
    is_compressed,
    pg_size_pretty(total_bytes)         AS size
FROM timescaledb_information.chunks
WHERE hypertable_name = 'transactions'
  AND range_end < NOW() - INTERVAL '6 months'
ORDER BY range_start ASC;
```

### Passo 2 — Garantir compressão dos chunks elegíveis

```sql
-- Comprimir chunks não comprimidos antes de remover (libera mais espaço)
SELECT compress_chunk(
    chunk.schema_name || '.' || chunk.table_name
)
FROM timescaledb_information.chunks chunk
WHERE hypertable_name = 'transactions'
  AND range_end < NOW() - INTERVAL '6 months'
  AND NOT is_compressed;
```

### Passo 3 — Drop dos chunks (lotes de 30 dias para controle)

```sql
-- IMPORTANTE: testar com 1 chunk primeiro
-- Identifique o chunk mais antigo:
SELECT chunk_schema || '.' || chunk_name
FROM timescaledb_information.chunks
WHERE hypertable_name = 'transactions'
  AND range_end < NOW() - INTERVAL '12 months'
ORDER BY range_start ASC
LIMIT 1;

-- Drop do chunk piloto (substitua com o nome real):
-- SELECT drop_chunks('transactions', older_than => '2023-12-01'::timestamptz);
```

```sql
-- Após validar o piloto, executar para todos os chunks de 6+ meses:
SELECT drop_chunks(
    'transactions',
    older_than => NOW() - INTERVAL '6 months'
);
```

### Passo 4 — Verificar liberação de espaço

```sql
SELECT
    pg_size_pretty(total_bytes)         AS current_total,
    pg_size_pretty(table_bytes)         AS table,
    pg_size_pretty(index_bytes)         AS indexes
FROM hypertable_detailed_size('transactions');
```

### Passo 5 — VACUUM e análise pós-operação

```sql
-- TimescaleDB: após drop de chunks, o espaço é retornado ao OS automaticamente
-- Um VACUUM ANALYZE garante que o planner tem estatísticas atualizadas
ANALYZE transactions;
ANALYZE cagg_txn_hourly_volume;
ANALYZE cagg_txn_daily_settlement_latency;
```

---

## Checkpoints de Validação

```sql
-- Confirmar que os CAGGs continuam intactos
SELECT COUNT(*) FROM cagg_txn_hourly_volume
WHERE bucket >= '2024-01-01' AND bucket < NOW() - INTERVAL '6 months';
-- Deve retornar o mesmo valor do Passo 4 das validações iniciais

-- Confirmar que queries analíticas ainda funcionam normalmente
SELECT
    date_trunc('month', bucket) AS month,
    type,
    SUM(txn_count) AS total_txn
FROM cagg_txn_hourly_volume
WHERE bucket >= NOW() - INTERVAL '12 months'
GROUP BY 1, 2
ORDER BY 1 DESC, 3 DESC
LIMIT 20;
```

---

## Rollback

`drop_chunks` não tem rollback automático para dados raw — uma vez executado, os chunks foram. O rollback é via backup do S3:

1. Identificar o backup anterior à operação no S3
2. Restaurar em banco temporário (não sobrescrever produção)
3. Exportar os chunks específicos e reimportar via `COPY`
4. Forçar refresh dos CAGGs

Por isso: sempre tirar snapshot antes de executar `drop_chunks` em produção.

```sql
-- Registrar o timestamp antes da operação para auditoria
SELECT NOW() AS pre_operation_timestamp;
```

---

## Comunicação

**Abertura (antes de iniciar):**
> "Manutenção programada no TimescaleDB para liberar storage. Produção permanece operacional. Dashboards analíticos podem ter latência marginal nos próximos 15-30 min."

### Após conclusão:

**Conclusão:**
> "Manutenção concluída. Storage reduzido de 92% para X%. Dados históricos continuam disponíveis via Continuous Aggregates. Sem impacto operacional. Próxima revisão de capacity: [data]."

---

## Ações preventivas

1. Configurar alarme em 70% (warning) e 85% (critical) — não esperar 92% para agir
2. Se 90 dias de raw está enchendo o storage com frequência, avaliar reduzir para 60 dias
3. Revisão trimestral de crescimento projetado vs storage provisionado
4. Confirmar que o compression job está rodando — chunks > 7 dias devem estar comprimidos

```sql
-- Verificar se compression job está ativo
SELECT job_id, proc_name, last_run_started_at, last_run_status, next_start
FROM timescaledb_information.jobs
WHERE proc_name = 'policy_compression';
```
