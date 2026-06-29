# CHALLENGE-ANSWERS.md — Mapa de Respostas por Item

Referência rápida de onde está cada entrega. Organizado por bloco/parte para facilitar navegação durante a apresentação.

---

## Desafio 1 — Performance e Tuning de Queries

### Parte A — TimescaleDB

| Item | Localização |
|------|-------------|
| Schema (transactions, accounts, reconciliation_events) | `init/timescaledb/01_schema.sql` |
| Hypertable: chunk_time_interval = 1 day + justificativa | `init/timescaledb/01_schema.sql` (comentários) |
| Seed 10M transações (distribuição realista) | `desafio-1/seed/generate_data.py` — default 500K, escalável |
| CAGG: volume/hora por tipo | `init/timescaledb/02_policies.sql` → `cagg_txn_hourly_volume` |
| CAGG: P95/P99 latência por instituição/dia | `init/timescaledb/02_policies.sql` → `cagg_txn_daily_settlement_latency` |
| Retenção raw 90 dias | `init/timescaledb/02_policies.sql` → `add_retention_policy` |
| Retenção CAGGs 2 anos | `init/timescaledb/02_policies.sql` |
| Compressão chunks > 7 dias | `init/timescaledb/02_policies.sql` → `add_compression_policy` |
| Q1: Volume/valor por tipo e status (6 meses) | `desafio-1/queries/Q1_volume_tipo_status.sql` |
| Q2: Divergências reconciliação (30 dias) | `desafio-1/queries/Q2_reconciliacao_divergencias.sql` |
| Q3: Top 20 instituições (90 dias) | `desafio-1/queries/Q3_top_instituicoes.sql` |
| Q4: Detecção de duplicatas (janela 5 min) | `desafio-1/queries/Q4_transacoes_duplicadas.sql` |
| EXPLAIN ANALYZE + índices justificados | comentários em cada arquivo de query |
| Q5: time_bucket_gapfill + locf/interpolate (48h) | `desafio-1/queries/Q5_timescale_series_temporais.sql` |
| Sanitização LGPD em chunks comprimidos | ver abaixo |

#### Item 9 — LGPD: Sanitização de chunks comprimidos

O TimescaleDB não permite UPDATE direto em chunks comprimidos — precisa descomprimir, modificar e recomprimir. O procedimento é:

```sql
-- 1. Identificar o chunk que contém o registro com PII
SELECT chunk_name, range_start, range_end
FROM timescaledb_information.chunks
WHERE hypertable_name = 'transactions'
  AND range_start <= '2026-03-15'::timestamptz
  AND range_end   >  '2026-03-15'::timestamptz;

-- 2. Descomprimir o chunk específico (apenas esse chunk, sem afetar os outros)
SELECT decompress_chunk('_timescaledb_internal._hyper_1_42_chunk');

-- 3. Executar o UPDATE/DELETE para sanitizar o PII
UPDATE transactions
SET metadata = jsonb_set(metadata, '{holder_name}', '"[REMOVIDO - LGPD]"')
WHERE external_id = 'uuid-do-registro-solicitado'
  AND created_at BETWEEN '2026-03-15' AND '2026-03-16';

-- 4. Recomprimir o chunk
SELECT compress_chunk('_timescaledb_internal._hyper_1_42_chunk');
```

**Pontos de atenção:**
- Descompressão temporária aumenta o storage utilizado durante o processo
- Em escala (muitos registros com PII para remover), vale pensar em pseudonimização na ingestão
- Em Timescale Cloud o processo é o mesmo, mas requer acesso DBA e janela de manutenção

---

### Parte B — PostgreSQL Legado

| Item | Localização |
|------|-------------|
| Schema legado (users, accounts, institutions, parameters) | `init/postgres-legado/00_init.sql` |
| Seed sintético | `init/postgres-legado/00_init.sql` (seed de instituições reais) |
| Query 1 complexa + EXPLAIN ANALYZE | `desafio-1/queries/Q6_postgres_legado.sql` (Query 1) |
| Query 2 complexa + EXPLAIN ANALYZE | `desafio-1/queries/Q6_postgres_legado.sql` (Query 2) |
| Análise e recomendação | `desafio-1/migration-analysis.md` |

---

### Parte C — ClickHouse

| Item | Localização |
|------|-------------|
| Schema: engine, ORDER BY, PARTITION BY, compressão | `init/clickhouse/00_init.sql` (comentários extensos) |
| MV: resumo diário por instituição/tipo | `init/clickhouse/00_init.sql` → `mv_daily_institution_summary_mv` |
| MV: funil de status | `init/clickhouse/00_init.sql` → `mv_transaction_funnel_mv` |
| Dictionary: institution_code → detalhes | `init/clickhouse/00_init.sql` → `dict_institutions` |
| Justificativa Dictionaries vs JOINs | comentários no próprio `00_init.sql` |
| Query Grafana: taxa de sucesso Pix 24h + delta D-1 | `desafio-1/queries/Q7_clickhouse_pix_success_rate.sql` |
| Endpoint API consultando ClickHouse | `desafio-1/api/` — ver abaixo |

#### Item 5 — API consultando ClickHouse

API FastAPI com 4 endpoints, servida na porta 8080 (sobe com o docker-compose):

```
desafio-1/api/
├── main.py           ← endpoints FastAPI + clickhouse-connect
├── requirements.txt
└── Dockerfile
```

**Endpoints disponíveis:**

| Endpoint | Caso de uso |
|---|---|
| `GET /health` | Probe de liveness — verifica conectividade com ClickHouse |
| `GET /volume/realtime?horas=1` | Painel de operações — volume por tipo/status na última hora |
| `GET /volume/institution/{code}?horas=24` | Regra de negócio — volume de uma instituição (ex.: checar limite diário) |
| `GET /volume/daily?dias=7` | Relatório de fechamento — lê da Materialized View pré-agregada |
| `GET /anomalies/spike?threshold_pct=50` | Alerta automático — detecta picos vs média das 7h anteriores |

```bash
# Swagger UI (interativo)
open http://localhost:8080/docs

# Volume realtime última hora
curl "http://localhost:8080/volume/realtime?horas=1"

# Volume Itaú últimas 24h
curl "http://localhost:8080/volume/institution/ITAU0001?horas=24"

# Picos acima de 50% da média histórica
curl "http://localhost:8080/anomalies/spike?threshold_pct=50"
```

Demonstra o ClickHouse como backend de aplicação — não apenas dashboards. As queries usam `FINAL` (ReplacingMergeTree), parâmetros tipados (sem concatenação de string) e lêem das Materialized Views quando disponível.

---

## Desafio 2 — Pipelines e Arquitetura

### Parte A — Pipeline TimescaleDB → ClickHouse

| Item | Localização |
|------|-------------|
| CDC Debezium + Kafka | `desafio-2/pipeline/debezium/` + `docker-compose.yml` |
| Justificativa da abordagem | `desafio-2/ADR.md` |
| Idempotência (ReplacingMergeTree) | `init/clickhouse/00_init.sql` + `consumer/main.py` |
| Retry + DLQ | `consumer/main.py` → `_insert_with_retry()` |
| Logs estruturados JSON | `consumer/logging_utils.py` |
| Métricas lag/throughput | `consumer/metrics.py` (Prometheus) |
| Tratamento de mutações pending→settled | `consumer/transformer.py` + ADR.md |

### Parte B — Legado PostgreSQL

| Item | Localização |
|------|-------------|
| Pipeline dados de referência → ClickHouse Dictionaries | `desafio-2/pipeline/debezium/connector-postgres-legado.json` + consumer |
| Frequência e consistência documentadas | `desafio-2/ADR.md` |
| Impacto migração para Aurora | `desafio-2/ADR.md` (seção "Onde entra o legado") |

### Parte C — Arquitetura

| Item | Localização |
|------|-------------|
| Diagrama arquitetural (todos os componentes + AWS) | `desafio-2/diagrams/architecture.md` (Mermaid) |
| ADR | `desafio-2/ADR.md` |

---

## Desafio 3 — Operação, Resiliência e Observabilidade

### Parte A — Backup e Recovery

| Item | Localização |
|------|-------------|
| Backup TimescaleDB (pg_dump) | `desafio-3/backup/backup.sh` |
| Backup PostgreSQL Legado | `desafio-3/backup/backup.sh` |
| Backup ClickHouse (BACKUP DATABASE nativo) | `desafio-3/backup/backup.sh` |
| AWS S3 + lifecycle | comentários no próprio backup.sh |
| Demo recovery (DELETE + restore + validação) | `desafio-3/backup/restore.sh` + procedimento abaixo |
| Runbook storage 92% | `desafio-3/runbook.md` |

#### Procedimento de Recovery (Demo)

```bash
# 1. Contar registros ANTES
docker exec trio-timescaledb psql -U trio -d trio_transactions \
    -c "SELECT COUNT(*) AS antes FROM transactions WHERE created_at BETWEEN '2026-06-01' AND '2026-06-07'"

# 2. Simular perda (DELETE de uma semana)
docker exec trio-timescaledb psql -U trio -d trio_transactions \
    -c "DELETE FROM transactions WHERE created_at BETWEEN '2026-06-01' AND '2026-06-07'"

# 3. Confirmar perda
docker exec trio-timescaledb psql -U trio -d trio_transactions \
    -c "SELECT COUNT(*) AS depois_delete FROM transactions WHERE created_at BETWEEN '2026-06-01' AND '2026-06-07'"
# Esperado: 0

# 4. Criar backup antes de restore (snapshot do estado atual)
bash desafio-3/backup/backup.sh timescaledb

# 5. Restore (usa o último backup disponível)
bash desafio-3/backup/restore.sh timescaledb \
    /tmp/trio_backups/timescaledb/trio_transactions_YYYYMMDD_HHMMSS.dump

# 6. Validar recovery
docker exec trio-timescaledb psql -U trio -d trio_transactions \
    -c "SELECT COUNT(*) AS apos_restore FROM transactions WHERE created_at BETWEEN '2026-06-01' AND '2026-06-07'"
# Esperado: igual ao valor ANTES
```

---

### Parte B — Observabilidade

Dashboards provisionados automaticamente via Grafana:

| Dashboard | Arquivo |
|-----------|---------|
| TimescaleDB | `desafio-3/grafana/dashboards/timescaledb.json` |
| ClickHouse | `desafio-3/grafana/dashboards/clickhouse.json` |
| Pipeline | `desafio-3/grafana/dashboards/pipeline.json` |
| PostgreSQL Legado | `desafio-3/grafana/dashboards/postgres-legado.json` |

5 alertas críticos: ver abaixo.

#### 5 Alertas Críticos de Produção

| # | Métrica | Threshold | Severidade | AWS |
|---|---------|-----------|------------|-----|
| 1 | Consumer lag Kafka | > 10.000 msg por 5min | SEV-2 | CloudWatch Custom Metric → SNS |
| 2 | Última inserção ClickHouse | > 2 min atrás | SEV-1 | CloudWatch → SNS → PagerDuty |
| 3 | Storage TimescaleDB/ClickHouse | > 80% / > 90% | SEV-2 / SEV-1 | CloudWatch Disk → SNS |
| 4 | Taxa de falha Pix | > 5% na última 1h | SEV-1 | CloudWatch → SNS → Slack + PagerDuty |
| 5 | Conexões ativas TimescaleDB | > 180 de max 200 | SEV-2 | CloudWatch RDS → SNS |

---

### Parte C — Incidente SEV-1

Tudo em `desafio-3/incident-response.md`:
- Seção 1: linha de investigação (triagem → pipeline → AWS)
- Seção 2: árvore de hipóteses com probabilidades estimadas
- Seções 3 e 4: resolução das hipóteses H1 e H2 (mais prováveis)
- Seção 5: ações pós-incidente com responsáveis e prazos
- Seção 6: template de comunicação (canal #alerts, stakeholders, post-mortem)
