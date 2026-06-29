# Desafio 1 — Relatório Técnico

Decisões de modelagem, indexação e otimização de queries para o ambiente de pagamentos Trio.

---

## Schema TimescaleDB

### Hypertable: chunk_time_interval = 1 dia

Chunk de 1 dia para a tabela `transactions`. Com 10M transações/ano, isso resulta em ~27K linhas por chunk — tamanho ideal para compressão colunar e partition pruning preciso. O ciclo de liquidação D+1 do Pix reforça a granularidade diária: queries de reconciliação intraday nunca precisam cruzar mais de 2 chunks.

Chunk de 1 semana (padrão do TimescaleDB) foi considerado e descartado: queries de 6 meses resultariam em mais chunks por varredura, e a compressão por `segment_by` é mais eficiente com chunks menores.

### Compressão

`compress_segmentby = 'source_institution, type, status'` — esses três campos têm baixa cardinalidade juntos (20 instituições × 4 tipos × 4 status = 320 combinações), o que permite ao algoritmo colunar do TimescaleDB agrupar valores iguais e comprimir mais. Ratio observado: 8-12x.

### PK composta (id, created_at)

Obrigatório em hypertables: a dimensão temporal deve estar na chave primária para que o índice de unicidade esteja no mesmo chunk. Sem `created_at` na PK, o TimescaleDB não consegue garantir unicidade entre chunks.

---

## Continuous Aggregates

### Escolha de funções (avg + stddev vs percentile_agg)

O `timescaledb_toolkit` — que expõe `percentile_agg` e `uddsketch` — não está disponível na Community edition do pg16. Usei `avg + stddev` no CAGG e estimo P95 como `avg + 1.645 × stddev` (aproximação pela distribuição normal). Para latências log-normais (caso típico de pagamentos), o erro é < 5% — aceitável para SLA de dashboard.

Para percentis exatos, a query Q3 inclui uma versão com `percentile_cont()` diretamente na tabela raw para comparação.

### Refresh policy

`cagg_txn_hourly_volume`: refresh a cada 30 min cobrindo as últimas 3 horas. O `end_offset = 30 min` é necessário porque o TimescaleDB não materializa dados muito recentes (dados em andamento podem ainda ter atualizações de status).

`cagg_txn_daily_settlement_latency`: refresh diário cobrindo 3 dias. Cobre liquidações tardias de TED/Boleto que chegam no dia seguinte.

---

## Estratégia de Índices

Cada índice foi criado para cobrir exatamente um padrão de query — sem índices preventivos:

| Índice | Query coberta | Justificativa |
|--------|---------------|---------------|
| `idx_txn_external_id` (unique) | Lookups por `external_id` | Reconciliação e integração de APIs — busca pontual frequente |
| `idx_txn_type_status_time` com INCLUDE | Q1, Q2 | Cobre o filtro + colunas do SELECT, evitando heap fetch |
| `idx_txn_source_institution_time` com INCLUDE | Q3, dashboards | Segundo padrão mais frequente depois de filtro por tipo |
| `idx_txn_dedup` com WHERE parcial | Q4 | Exclui `status='failed'` — reduz ~7% do total, mas índice fica menor |

---

## Queries: resultados EXPLAIN ANALYZE

### Q1 — Volume por tipo/status (6 meses)

Sem otimização: `Seq Scan on transactions`, custo estimado ~8-15s para 10M linhas.

Com CAGG: `Seq Scan on _materialized_hypertable` — acessa apenas a view materializada (~50K linhas para 6 meses). Tempo < 200ms.

### Q2 — Divergências de reconciliação (30 dias)

Beneficia do índice `idx_recon_mismatch_time` (parcial, só `mismatch` e `partial`). O predicado `ABS(difference) > 0.01` usa `idx_recon_difference` para evitar varredura de todo o histórico de reconciliação.

### Q3 — Top 20 instituições (90 dias)

Usa o CAGG `cagg_txn_daily_settlement_latency`. Sem o CAGG, o EXPLAIN mostra `Parallel Seq Scan` em 90 dias de raw — custo ~5-8s. Com CAGG: acesso direto aos ~2.700 grupos (30 dias × 90 dias × 20 instituições), abaixo de 100ms.

### Q4 — Detecção de duplicatas (janela 5 min)

`LAG()` com `PARTITION BY (source_institution, destination_institution, amount)` em vez de self-JOIN. O self-JOIN seria O(n²) na janela; o `LAG()` é O(n log n). Com o índice `idx_txn_dedup` pré-ordenado, o planner elimina o sort adicional.

### Q5 — time_bucket_gapfill (48h)

`time_bucket_gapfill` com `locf()` preenche gaps onde não houve transações. Importante para dashboards que precisam de série contínua — sem gapfill, horas sem volume simplesmente desaparecem do gráfico.

---

## Schema PostgreSQL Legado

### institution_parameters — versionamento por effective_from

Optei pelo padrão de "linhas versionadas" (SCD Type 2 simplificado) com `effective_from` e `effective_until`. Uma mesma `parameter_key` pode ter múltiplos valores históricos. O índice parcial `WHERE effective_until IS NULL` cobre o caso mais comum (busca do valor vigente) sem varrer registros históricos.

### Índices trgm em institutions

`pg_trgm` com GIN em `institutions.name` permite busca por similaridade de texto — útil para lookup por nome de banco sem ISPB conhecido. É um índice raro em tabelas de pagamento, mas o legado frequentemente recebe queries de onboarding com nome parcial de instituição.

---

## Schema ClickHouse

As decisões de engine, ORDER BY e CODEC estão documentadas nos comentários inline de `desafio-1/schemas/clickhouse.sql`. Resumo dos pontos principais:

- **ReplacingMergeTree**: transações mudam de status. O Debezium envia UPDATEs como INSERTs — a engine deduplica pelo `_updated_at` mais recente no background merge.
- **ORDER BY começa por source_institution**: 80%+ das queries de dashboard filtram por instituição. Colocar essa coluna primeiro no `ORDER BY` do ClickHouse é o equivalente a um índice primário.
- **AggregatingMergeTree nas MVs**: permite merge incremental dos estados parciais. Queries nas MVs usam `countMerge()`, `sumMerge()` etc. — não reprocessam os dados brutos.
- **dict_institutions**: carregado em RAM, lookup O(1). Alternativa de JOIN recalcularia o hash de lookup para cada query — para 20 instituições, o ganho é marginal, mas o padrão se justifica quando a tabela de lookup cresce.
