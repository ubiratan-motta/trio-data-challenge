# Arquitetura — Plataforma de Dados Trio

## Diagrama de Fluxo de Dados

```mermaid
flowchart TB
    subgraph Sources["Fontes de Dados"]
        APP["Aplicações de Pagamento\n(Pix, TED, Boleto, Cartão)"]
        LEGACY["Sistemas Legados\n(Onboarding, CRM)"]
    end

    subgraph Transactional["Camada Transacional (AWS)"]
        direction TB
        TSB["TimescaleDB\n(Timescale Cloud)\nporta 5432\nHypertable: transactions\nCAGGs: hourly_volume, daily_latency"]
        PG["PostgreSQL Legado\n(Aurora PostgreSQL)\nporta 5433\nDados de referência:\ninstitutions, users, accounts"]
    end

    subgraph CDC["Camada CDC (Debezium + Kafka)"]
        direction LR
        DEB1["Debezium Connector\ntimescaledb-connector\n(plugin: pgoutput)"]
        DEB2["Debezium Connector\npostgres-legado-connector"]
        KAFKA["Apache Kafka\n(MSK em produção)\nRetention: 7d\nPartitions: 3"]
        KC["Kafka Connect\n(porta 8083)"]
    end

    subgraph Pipeline["Consumer Pipeline (Python)"]
        CONSUMER["Pipeline Consumer\n• Batch: 500 rows / 5s\n• Retry: exponential backoff\n• DLQ: trio.dlq.*\n• Métricas: Prometheus :8000"]
    end

    subgraph Analytics["Camada Analítica"]
        CH["ClickHouse\n(porta 8123/9000)\ntransactions: ReplacingMergeTree\nmv_daily_summary: AggregatingMergeTree\ndict_institutions: Dictionary"]
    end

    subgraph Consumers["Consumidores de Dados"]
        GF["Grafana\n(porta 3000)\nDashboards:\n• Pipeline\n• TimescaleDB\n• ClickHouse\n• PG Legado"]
        API["API de Operações\n(Python Flask)\nVolume em tempo real\nJSON endpoint"]
        DC["Data Champions\n(Grafana / Hex)\nComercial, Financeiro,\nMarketing"]
    end

    subgraph AWS["Serviços AWS (Produção)"]
        S3["S3\nBackups + Lifecycle\n30d→IA→Glacier"]
        CW["CloudWatch\nAlarms + Logs\n+ Dashboards"]
        SNS["SNS\nAlertas →\nPagerDuty/Slack"]
        VPC["VPC\nPrivate Subnets\nSecurity Groups"]
        IAM["IAM\nRoles + Policies\nLeast Privilege"]
    end

    APP -->|INSERT/UPDATE| TSB
    LEGACY -->|INSERT/UPDATE| PG

    TSB -->|WAL logical replication| DEB1
    PG -->|WAL logical replication| DEB2
    DEB1 -->|CDC events| KC
    DEB2 -->|CDC events| KC
    KC -->|produce| KAFKA

    KAFKA -->|consume\ntrio.timescaledb.*\ntrio.legado.*| CONSUMER
    CONSUMER -->|INSERT JSONEachRow\nHTTP 8123| CH
    CONSUMER -->|failed messages| DLQ["DLQ Topics\ntrio.dlq.*"]

    CH -->|query| GF
    CH -->|query| API
    CH -->|query| DC

    TSB -->|pg_dump| S3
    PG -->|pg_dump| S3
    CH -->|BACKUP TO Disk| S3

    TSB & PG & CH & KAFKA & CONSUMER -->|metrics/logs| CW
    CW -->|alarm| SNS

    TSB & PG & CH & KAFKA -->|deployed inside| VPC
    VPC -->|secured by| IAM
```

## SLAs Esperados

| Fluxo | Latência Target | Frequência |
|---|---|---|
| Aplicação → TimescaleDB | < 50ms p99 | Tempo real |
| TimescaleDB → Kafka (WAL) | < 500ms | Eventos CDC |
| Kafka → ClickHouse (consumer) | < 30s (batch flush) | Contínuo |
| ClickHouse → Grafana | < 2s (query) | On-demand |
| Dados frescos nos dashboards | < 60s de lag | Contínuo |

## Pontos de Falha e Mitigações

| Componente | Falha | Mitigação |
|---|---|---|
| TimescaleDB | Indisponibilidade | Timescale Cloud: HA automático, Multi-AZ |
| Replication Slot | Slot invalidado | Monitoramento de `pg_replication_slots`; alerta em `restart_lsn` antigo |
| Kafka | Broker down | MSK Multi-AZ; replicação de partições (RF=3) |
| Consumer | Crash/OOM | `restart: unless-stopped`; DLQ captura mensagens não processadas |
| ClickHouse | Disco cheio | Alerta CloudWatch em 70%/85%; TTL automático de partições antigas |
| Security Groups | Bloqueio de conectividade | Teste de conectividade em runbooks de mudança; alerta de consumer lag |
