# Trio Data Challenge — Progresso

Tudo concluído. Checklist abaixo para referência rápida.

---

## Checklist Detalhado

### Infraestrutura Base
- [x] docker-compose.yml atualizado (Kafka + Debezium + consumer + limites 8GB)
- [x] .env.example atualizado com todas variáveis
- [x] Grafana provisioning de dashboards e datasources
- [x] Volumes e rede configurados

### Desafio 1 — Performance e Tuning de Queries

#### Parte A — TimescaleDB
- [x] Schema: tabelas `transactions`, `accounts`, `reconciliation_events`
- [x] Hypertable `transactions` com `chunk_time_interval = 1 day` + justificativa
- [x] Script Python de seed (default 500K, escalável via --rows)
- [x] Continuous Aggregate: volume/hora por tipo/status
- [x] Continuous Aggregate: P95/P99 latência por instituição/dia (percentile_agg)
- [x] Política de retenção: 90 dias raw
- [x] Política de compressão: chunks > 7 dias (segmentby por institution+type+status)
- [x] Retention policy: aggregates por 2 anos
- [x] Q1: Volume/valor por tipo e status (6 meses) — usa CAGG
- [x] Q2: Divergências reconciliação (30 dias) — índice parcial mismatch
- [x] Q3: Top 20 instituições (90 dias) — approx_percentile via CAGG
- [x] Q4: Detecção de duplicatas (janela 5 min) — LAG() window function
- [x] Q5: time_bucket_gapfill + locf/interpolate (48h)
- [x] EXPLAIN ANALYZE comentado em todas as queries
- [x] Documentação LGPD — sanitização via decompress + UPDATE + compress

#### Parte B — PostgreSQL Legado
- [x] Schema: `institutions`, `users`, `accounts`, `institution_parameters`
- [x] Seed: 20 instituições financeiras reais (ISPB BACEN)
- [x] Query 1: Contas ativas por instituição (agregações + JOIN)
- [x] Query 2: Configurações vigentes (JOIN múltiplas tabelas + JSONB)
- [x] migration-analysis.md

#### Parte C — ClickHouse
- [x] Schema: `transactions` (ReplacingMergeTree + compressão por coluna)
- [x] Justificativa engine, ORDER BY, PARTITION BY
- [x] MV: resumo diário por instituição/tipo (AggregatingMergeTree)
- [x] MV: funil de status
- [x] Dictionary: `dict_institutions`
- [x] Query Grafana: taxa de sucesso Pix 24h + delta D-1
- [x] API FastAPI (`desafio-1/api/`) — 4 endpoints, Dockerfile, sobe no compose (porta 8080)

### Desafio 2 — Pipelines e Arquitetura
- [x] Conector Debezium TimescaleDB
- [x] Conector Debezium PostgreSQL legado
- [x] Consumer Python (Kafka → ClickHouse) — batch, retry, DLQ
- [x] Logs estruturados JSON
- [x] Métricas Prometheus
- [x] Script de registro dos conectores
- [x] Tratamento de mutações documentado (ReplacingMergeTree)
- [x] Diagrama arquitetural (Mermaid, inclui AWS)
- [x] ADR.md

### Desafio 3 — Operação, Resiliência e Observabilidade
- [x] backup.sh (3 bancos)
- [x] restore.sh com validação
- [x] Dashboard Grafana: TimescaleDB
- [x] Dashboard Grafana: ClickHouse
- [x] Dashboard Grafana: Pipeline
- [x] Dashboard Grafana: PostgreSQL Legado
- [x] 5 alertas críticos documentados
- [x] Runbook: storage 92%
- [x] Incident response: SEV-1 war room

### Documentação
- [x] PROGRESS.md
- [x] README.md (setup completo + reproduzível)
- [x] CHALLENGE-ANSWERS.md
- [x] desafio-1/migration-analysis.md
- [x] desafio-1/REPORT.md
- [x] desafio-1/schemas/ (DDL de referência — 3 bancos)
- [x] desafio-2/ADR.md
- [x] desafio-3/runbook.md
- [x] desafio-3/incident-response.md
- [x] desafio-2/diagrams/architecture.md
- [x] docs/ (README, data-model, query-guide)

---

## Decisões principais

- Pipeline via CDC (Debezium + Kafka) — baixa latência, captura DELETEs, DLQ nativo
- TimescaleDB Community (pg16) — CAGGs, compressão e retenção funcionais; percentis via avg+stddev
- ClickHouse com `ReplacingMergeTree` — lida com mutações pending→settled sem lógica extra no consumer
- Seed em Python + psycopg2 COPY — muito mais rápido que INSERT em loop para 500K+ linhas
- Limites de RAM no compose calculados para 8GB: TimescaleDB 1.5G, ClickHouse 1.5G, Kafka 512M
- API FastAPI (`desafio-1/api/`) — demonstra ClickHouse como backend de aplicação além de dashboards
