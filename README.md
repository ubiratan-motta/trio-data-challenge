# Trio Data Challenge

Solução para o desafio técnico da Trio Grupo Financeiro.  
Tudo sobe com um único `docker-compose up -d`: TimescaleDB, PostgreSQL legado, ClickHouse, Kafka + Debezium, consumer Python, API FastAPI e Grafana.

---

## Requisitos

| Software | Versão mínima |
|---|---|
| Docker | 24.x |
| Docker Compose | v2.x |
| Python | 3.11+ (para o seed script) |
| RAM disponível | 6 GB (8 GB recomendado) |
| Disco | 10 GB livres |

---

## Quick Start

```bash
# 1. Configure variáveis de ambiente
cp .env.example .env

# 2. Suba toda a infraestrutura
docker-compose up -d

# 3. Aguarde todos os serviços ficarem healthy (~ 2-3 min)
docker-compose ps

# 4. Instale dependências do seed script
pip install -r desafio-1/seed/requirements.txt

# 5. Gere dados sintéticos (500K transações por padrão para 8GB RAM)
python desafio-1/seed/generate_data.py

# 6. Registre os conectores Debezium (pipeline CDC)
bash desafio-2/pipeline/scripts/register_connectors.sh

# 7. Acesse o Grafana: http://localhost:3000  (admin / admin)
```

## Serviços

| Serviço | Porta(s) | Credenciais | Descrição |
|---|---|---|---|
| TimescaleDB | `5432` | trio / trio2024 | Banco transacional principal (hypertable) |
| PostgreSQL Legado | `5433` | trio / trio2024 | Legado — candidato a Aurora |
| ClickHouse HTTP | `8123` | trio / trio2024 | Motor analítico (REST API) |
| ClickHouse Native | `9000` | trio / trio2024 | Protocolo nativo |
| Kafka | `9092` | — | Broker de eventos CDC |
| Kafka Connect | `8083` | — | Debezium (REST API de conectores) |
| Transactions API | `8080` | — | FastAPI → ClickHouse (Swagger: /docs) |
| Grafana | `3000` | admin / admin | Dashboards |

## Conexões

```bash
# TimescaleDB
psql -h localhost -p 5432 -U trio -d trio_transactions

# PostgreSQL Legado
psql -h localhost -p 5433 -U trio -d trio_legado

# ClickHouse (HTTP)
curl "http://localhost:8123/?user=trio&password=trio2024&database=trio_analytics" --data "SELECT 1"

# Transactions API (Swagger UI)
open http://localhost:8080/docs

# Kafka Connect (status dos conectores)
curl http://localhost:8083/connectors | python3 -m json.tool

# Grafana: http://localhost:3000 — Datasources pré-configurados
```

## Estrutura

```
trio-data-challenge/
├── README.md
├── PROGRESS.md               ← status de cada tarefa do desafio
├── CHALLENGE-ANSWERS.md      ← respostas organizadas por item do PDF
├── docker-compose.yml
├── .env.example
├── init/
│   ├── timescaledb/          ← Extensions + schema + CAGGs + políticas + replicação
│   ├── postgres-legado/      ← Schema legado + seed de instituições
│   ├── clickhouse/           ← Schema + materialized views + dictionary
│   └── grafana/provisioning/ ← Datasources + dashboards provisioning
│
├── desafio-1/
│   ├── api/                  ← FastAPI direto no ClickHouse (4 endpoints, Dockerfile)
│   ├── seed/                 ← Script Python de geração de dados sintéticos
│   ├── queries/              ← Q1-Q7: queries otimizadas com EXPLAIN ANALYZE
│   ├── schemas/              ← DDL limpo dos 3 bancos (referência)
│   ├── migration-analysis.md ← Análise PostgreSQL → Aurora
│   └── REPORT.md             ← Decisões técnicas
│
├── desafio-2/
│   ├── pipeline/
│   │   ├── debezium/         ← Conectores Debezium (TimescaleDB + Legado)
│   │   ├── consumer/         ← Kafka → ClickHouse consumer Python
│   │   └── scripts/          ← register_connectors.sh
│   ├── diagrams/             ← Diagrama arquitetural
│   └── ADR.md                ← Architecture Decision Record
│
├── desafio-3/
│   ├── backup/               ← backup.sh + restore.sh
│   ├── grafana/dashboards/   ← 4 dashboards JSON (TimescaleDB, ClickHouse, Pipeline, PG)
│   ├── runbook.md            ← Storage 92% no Timescale Cloud
│   └── incident-response.md  ← War room SEV-1
│
└── docs/
    ├── README.md             ← Índice da documentação
    ├── data-model.md         ← Referência de tabelas e colunas
    └── query-guide.md        ← Como executar as queries
```

---

## Desafio 1 — Queries e API

```bash
# Q1: Volume por tipo/status (últimos 6 meses)
psql -h localhost -p 5432 -U trio -d trio_transactions \
     -f desafio-1/queries/Q1_volume_tipo_status.sql

# Q4: Detecção de duplicatas (últimas 24h)
psql -h localhost -p 5432 -U trio -d trio_transactions \
     -f desafio-1/queries/Q4_transacoes_duplicadas.sql

# Q7: Taxa de sucesso Pix (ClickHouse)
curl "http://localhost:8123/?user=trio&password=trio2024&database=trio_analytics" \
     --data-urlencode "query@desafio-1/queries/Q7_clickhouse_pix_success_rate.sql"

# API FastAPI — volume em tempo real
curl "http://localhost:8080/volume/realtime?horas=1"

# API FastAPI — volume por instituição
curl "http://localhost:8080/volume/institution/ITAU0001?horas=24"

# API FastAPI — detecção de picos anômalos
curl "http://localhost:8080/anomalies/spike?threshold_pct=50"
```

## Desafio 2 — Pipeline

```bash
# Registrar conectores Debezium
bash desafio-2/pipeline/scripts/register_connectors.sh

# Lag do consumer
docker exec trio-kafka kafka-consumer-groups.sh \
    --bootstrap-server localhost:9092 \
    --describe --group trio-clickhouse-consumer

# Métricas Prometheus do consumer
curl http://localhost:8000/metrics | grep pipeline_
```

## Desafio 3 — Operações

```bash
# Backup completo
bash desafio-3/backup/backup.sh all

# Restore (DESTRUTIVO)
bash desafio-3/backup/restore.sh timescaledb <arquivo.dump>
```

---

## Decisões principais

- **TimescaleDB** `timescale/timescaledb:latest-pg16`: Community edition com CAGGs, compressão e retenção. Chunk de 1 dia alinha com liquidação D+1 e pruning eficiente.
- **Pipeline CDC**: Debezium + Kafka — baixa latência, captura DELETEs, DLQ. Ver [ADR](desafio-2/ADR.md).
- **ClickHouse** `ReplacingMergeTree`: lida com mutações pending→settled sem lógica extra. ORDER BY começa por `source_institution` (filtro mais frequente).
- **Consumer Python**: stateless, batching 500 registros ou 5s. `decimal.handling.mode=string` para evitar decodificação base64 do Debezium.
- **Transactions API**: FastAPI + clickhouse-connect direto no ClickHouse. Demonstra ClickHouse como backend de aplicação (não só dashboards) — volume realtime, limites por instituição, detecção de picos.

---

## Notas de RAM (8 GB)

O `docker-compose.yml` tem limites de memória ajustados para rodar em 8 GB.  
Para máquinas com 16 GB, pode aumentar `timescaledb: 3G` e `clickhouse: 3G` no `deploy.resources.limits`.

---

## Troubleshooting

| Sintoma | Diagnóstico |
|---|---|
| TimescaleDB não sobe | `docker logs trio-timescaledb` — imagem HA requer ~800MB; verificar memória |
| Grafana sem plugin CH | Aguardar 2-3 min; plugin instala na primeira inicialização |
| Debezium FAILED | `curl localhost:8083/connectors/.../status` — ver [runbook.md](desafio-3/runbook.md) |
| Consumer sem inserções | `docker logs trio-pipeline-consumer` — verificar conectividade com ClickHouse |
| API retorna 503 | `docker logs trio-transactions-api` — verificar se ClickHouse está healthy |
| Seed lento | Usar `--batch-size 5000` se memória permitir |
