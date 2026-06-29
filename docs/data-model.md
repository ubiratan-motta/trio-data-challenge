# Modelo de Dados

Visão geral das tabelas em cada banco de dados da plataforma.

---

## TimescaleDB (trio_transactions)

### accounts
Dado mestre de contas — não é hypertable.

| Coluna | Tipo | Notas |
|--------|------|-------|
| id | BIGSERIAL PK | |
| account_number | VARCHAR(20) | |
| institution_code | VARCHAR(8) | ISPB BACEN |
| holder_document | VARCHAR(18) | CPF ou CNPJ, somente dígitos |
| holder_name | VARCHAR(200) | |
| account_type | VARCHAR(10) | checking / savings / payment |
| status | VARCHAR(10) | active / inactive / blocked / closed |

### transactions (hypertable)
Particionada por `created_at` com chunk de 1 dia.

| Coluna | Tipo | Notas |
|--------|------|-------|
| id | BIGSERIAL | PK composta com created_at |
| external_id | UUID | ID externo (reconciliação) |
| amount | NUMERIC(15,2) | |
| currency | CHAR(3) | BRL por padrão |
| status | VARCHAR(12) | pending / settled / failed / reversed |
| type | VARCHAR(8) | pix / ted / boleto / card |
| source_institution | VARCHAR(8) | ISPB BACEN |
| destination_institution | VARCHAR(8) | ISPB BACEN |
| created_at | TIMESTAMPTZ | dimensão de particionamento |
| settled_at | TIMESTAMPTZ | null enquanto pending/failed |
| metadata | JSONB | dados extras por tipo de transação |

### reconciliation_events
Divergências entre valor esperado e recebido.

| Coluna | Tipo | Notas |
|--------|------|-------|
| id | BIGSERIAL PK | |
| transaction_id | BIGINT | ref para transactions |
| transaction_time | TIMESTAMPTZ | denormalizado (necessário para FK em hypertable) |
| event_type | VARCHAR(20) | match / mismatch / missing / duplicate / partial |
| amount_expected | NUMERIC(15,2) | |
| amount_received | NUMERIC(15,2) | |
| difference | NUMERIC(15,2) | coluna gerada: received - expected |

### Continuous Aggregates

| View | Granularidade | Colunas principais |
|------|---------------|--------------------|
| cagg_txn_hourly_volume | 1 hora | txn_count, total_amount, avg/min/max |
| cagg_txn_daily_settlement_latency | 1 dia × instituição | avg/stddev/min/max latency_seconds |

---

## PostgreSQL Legado (trio_legado)

### institutions
Cadastro de parceiros financeiros — fonte de verdade para Dictionaries do ClickHouse.

### users
Titulares de contas (PF e PJ) com KYC status e risk score.

### accounts
Contas dos usuários com limites diário/mensal e chave Pix.

### institution_parameters
Configurações por instituição, versionadas: `(institution_id, parameter_key, effective_from)` é UNIQUE. Consulta do valor vigente via `WHERE effective_until IS NULL`.

---

## ClickHouse (trio_analytics)

### transactions
Espelho analítico do TimescaleDB. `ReplacingMergeTree(_updated_at)` — deduplica por `(source_institution, type, created_at, id)` mantendo a versão mais recente.

### Materialized Views

| View | Engine | Uso |
|------|--------|-----|
| mv_daily_institution_summary | AggregatingMergeTree | Resumo diário por instituição/tipo |
| mv_transaction_funnel | AggregatingMergeTree | Funil de status com tempo médio |

### Dictionary
`dict_institutions`: lookup O(1) `institution_code → detalhes`. Carregado em RAM, refresh automático a cada 5-10 min.
