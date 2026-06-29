# Como executar as queries

Referência rápida para rodar e adaptar as queries do Desafio 1.

---

## TimescaleDB (Q1 a Q5)

```bash
# Conectar
psql -h localhost -p 5432 -U trio -d trio_transactions

# Executar um arquivo de query
psql -h localhost -p 5432 -U trio -d trio_transactions \
     -f desafio-1/queries/Q1_volume_tipo_status.sql

# Todas as queries disponíveis
desafio-1/queries/
  Q1_volume_tipo_status.sql         ← volume/valor por tipo e status (6 meses)
  Q2_reconciliacao_divergencias.sql ← divergências de reconciliação (30 dias)
  Q3_top_instituicoes.sql           ← top 20 instituições (90 dias)
  Q4_transacoes_duplicadas.sql      ← detecção de duplicatas (janela 5 min)
  Q5_timescale_series_temporais.sql ← série contínua com gapfill (48h)
```

## PostgreSQL Legado (Q6)

```bash
psql -h localhost -p 5433 -U trio -d trio_legado \
     -f desafio-1/queries/Q6_postgres_legado.sql
```

## ClickHouse (Q7)

```bash
# Via HTTP
curl "http://localhost:8123/?user=trio&password=trio2024&database=trio_analytics" \
     --data-urlencode "query@desafio-1/queries/Q7_clickhouse_pix_success_rate.sql"

# Via cliente nativo
docker exec trio-clickhouse clickhouse-client \
     --user trio --password trio2024 \
     --queries-file /queries/Q7_clickhouse_pix_success_rate.sql
```

---

## Verificar dados gerados

```sql
-- TimescaleDB: distribuição de transações por tipo
SELECT type, status, COUNT(*), ROUND(SUM(amount)::numeric, 2)
FROM transactions
GROUP BY type, status
ORDER BY type, COUNT(*) DESC;

-- Chunks criados e status de compressão
SELECT chunk_name, range_start, range_end, is_compressed,
       pg_size_pretty(total_bytes) AS size
FROM chunks_detailed_size('transactions')
ORDER BY range_start DESC LIMIT 10;

-- ClickHouse: verificar que o pipeline CDC está sincronizando
SELECT COUNT(*) FROM trio_analytics.transactions FINAL;
```
