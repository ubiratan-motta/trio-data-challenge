# Resposta a Incidente — SEV-1: Volume Zero no ClickHouse

**Cenário:** Dashboards Pix mostrando volume ZERO nas últimas 2h  
**Detecção:** 06h47 (horário de Brasília)  
**Impacto:** Time comercial, financeiro e painel de operações sem visibilidade de dados

---

## 1. Linha de Investigação (em ordem de execução)

### Fase 1 — Triagem inicial (0-5 min)

```bash
# 1. Confirmar: transações chegando no TimescaleDB?
docker exec trio-timescaledb psql -U trio -d trio_transactions \
    -c "SELECT COUNT(*), MAX(created_at) FROM transactions WHERE created_at >= NOW() - INTERVAL '2 hours'"
# Esperado: > 0 rows e created_at recente. Se ZERO, o problema é upstream (aplicação/Pix).
# Confirmado pelo time de ops: TimescaleDB está recebendo dados normalmente.

# 2. Confirmar: ClickHouse respondendo?
curl -sf "http://localhost:8123/?query=SELECT+1&user=trio&password=trio2024"
# Se não responder: problema no ClickHouse (crash, OOM, disco cheio)

# 3. Dados chegaram ao ClickHouse?
docker exec trio-clickhouse clickhouse-client --user trio --password trio2024 \
    --query "SELECT COUNT(*), MAX(created_at) FROM trio_analytics.transactions WHERE created_at >= NOW() - INTERVAL 2 HOUR"
# Se ZERO: problema no pipeline (Kafka/Debezium ou consumer)
# Se > 0: problema na query do Grafana (datasource, dashboard)
```

### Fase 2 — Diagnóstico do Pipeline (5-15 min)

```bash
# Status dos conectores Debezium
curl -s http://localhost:8083/connectors/trio-timescaledb-connector/status | python3 -m json.tool

# Consumer Kafka — verificar se está rodando
docker ps | grep trio-pipeline-consumer
docker logs --tail 100 trio-pipeline-consumer

# Kafka — verificar lag do consumer group
docker exec trio-kafka kafka-consumer-groups.sh \
    --bootstrap-server localhost:9092 \
    --describe --group trio-clickhouse-consumer

# Tópicos Kafka — há mensagens acumuladas?
docker exec trio-kafka kafka-run-class.sh kafka.tools.GetOffsetShell \
    --broker-list localhost:9092 \
    --topic trio.timescaledb.public.transactions

# Connectivity: consumer consegue alcançar ClickHouse?
docker exec trio-pipeline-consumer curl -sf http://clickhouse:8123/ping
```

### Fase 3 — Verificação AWS (15-25 min)

```
# CloudWatch Logs — Kafka Connect
aws logs filter-log-events \
    --log-group-name /trio/kafka-connect \
    --start-time $(date -d '3 hours ago' +%s000) \
    --filter-pattern "ERROR"

# VPC Security Groups — mudança recente
aws ec2 describe-security-groups --filters "Name=group-name,Values=trio-data-*"
aws cloudtrail lookup-events \
    --lookup-attributes AttributeKey=EventName,AttributeValue=AuthorizeSecurityGroupIngress \
    --start-time "$(date -d '12 hours ago' --iso-8601=seconds)"

# CloudWatch — métricas do consumer (se configurado)
aws cloudwatch get-metric-statistics \
    --namespace Trio/Pipeline \
    --metric-name ConsumerLag \
    --dimensions Name=Topic,Value=trio.timescaledb.public.transactions \
    --start-time "$(date -d '3 hours ago' --iso-8601=seconds)" \
    --end-time "$(date --iso-8601=seconds)" \
    --period 300 \
    --statistics Average
```

---

## 2. Árvore de Hipóteses (ordenadas por probabilidade)

### H1 — Security Group bloqueou comunicação entre pipeline-consumer e ClickHouse (MAIS PROVÁVEL)
**Probabilidade:** ~45%  
**Contexto:** Foi aplicada atualização de security group na noite anterior.  
**Evidência a verificar:** `docker exec trio-pipeline-consumer curl http://clickhouse:8123/ping` → timeout/refused

### H2 — Conector Debezium parou após manutenção do TimescaleDB (MUITO PROVÁVEL)
**Probabilidade:** ~30%  
**Contexto:** Manutenção de compressão de chunks pode ter afetado o slot de replicação lógica.  
**Evidência:** `curl http://localhost:8083/connectors/trio-timescaledb-connector/status` → FAILED ou task parada  
**Causa raiz específica:** A operação de compressão de chunks no TimescaleDB pode ter causado:
  - Invalidação do replication slot se o WAL retentions não cobriu o período de inatividade
  - Erro no conector ao tentar decodificar um WAL record de um chunk comprimido

### H3 — Consumer Python em crash loop (POSSÍVEL)
**Probabilidade:** ~15%  
**Contexto:** OOM, erro de desserialização de mensagem malformada, timeout de inserção no ClickHouse.  
**Evidência:** `docker ps` mostra container em Restarting; `docker logs trio-pipeline-consumer | tail -50`

### H4 — ClickHouse sem espaço em disco ou com problema de merge (POSSÍVEL)
**Probabilidade:** ~7%  
**Evidência:** `docker exec trio-clickhouse df -h /var/lib/clickhouse`; `SELECT * FROM system.errors ORDER BY last_error_time DESC LIMIT 5`

### H5 — Replication Slot do TimescaleDB invalidado (RARO mas crítico)
**Probabilidade:** ~3%  
**Contexto:** Se o slot Debezium não consumiu por muito tempo durante a manutenção e o WAL foi limpo.  
**Evidência:** `SELECT * FROM pg_replication_slots WHERE slot_name = 'debezium_timescaledb_slot'` — `active=false` e `restart_lsn` muito atrasado

---

## 3. Resolução — H1 (Security Group, hipótese mais provável)

### Diagnóstico

```bash
# Confirmar que pipeline-consumer não alcança ClickHouse
docker exec trio-pipeline-consumer curl -v http://clickhouse:8123/ping
# Se timeout: regra de SG bloqueando porta 8123

# Via AWS CLI — verificar regras do SG do ClickHouse
aws ec2 describe-security-groups \
    --filters "Name=group-name,Values=trio-clickhouse-sg" \
    --query "SecurityGroups[*].IpPermissions"
```

### Correção

```bash
# Opção 1 — Se no docker-compose (local/dev): containers na mesma rede — não deveria ocorrer
# Verificar se a rede trio-data-network está correta:
docker network inspect trio-data-network

# Opção 2 — Se em produção AWS:
# Adicionar regra de ingress no SG do ClickHouse para o SG do consumer
aws ec2 authorize-security-group-ingress \
    --group-id sg-XXXX \            # SG do ClickHouse
    --protocol tcp \
    --port 8123 \
    --source-group sg-YYYY           # SG do pipeline-consumer

# Verificar imediatamente após:
docker exec trio-pipeline-consumer curl -sf http://clickhouse:8123/ping
```

### Após restaurar conectividade

```bash
# Reiniciar o consumer para limpar estado de erro
docker restart trio-pipeline-consumer

# Monitorar logs — deve começar a consumir o backlog
docker logs -f trio-pipeline-consumer

# Verificar lag zerando no Kafka
docker exec trio-kafka kafka-consumer-groups.sh \
    --bootstrap-server localhost:9092 \
    --describe --group trio-clickhouse-consumer
```

---

## 4. Resolução — H2 (Conector Debezium parado)

```bash
# Verificar estado do conector
curl -s http://localhost:8083/connectors/trio-timescaledb-connector/status

# Se FAILED: reiniciar
curl -X POST http://localhost:8083/connectors/trio-timescaledb-connector/restart

# Se o slot de replicação foi invalidado (restart_lsn muito antigo):
# 1. Deletar o conector
curl -X DELETE http://localhost:8083/connectors/trio-timescaledb-connector

# 2. Dropar o slot no TimescaleDB
docker exec trio-timescaledb psql -U trio -d trio_transactions \
    -c "SELECT pg_drop_replication_slot('debezium_timescaledb_slot')"

# 3. Recriar o conector (vai fazer snapshot inicial + CDC a partir daí)
curl -X POST -H "Content-Type: application/json" \
    --data @desafio-2/pipeline/debezium/connector-timescaledb.json \
    http://localhost:8083/connectors
```

> ⚠️ **Atenção:** Recriar o conector faz um novo snapshot (full load). Durante o snapshot, haverá carga adicional no TimescaleDB. Em produção, fazer isso em horário de menor volume.

---

## 5. Ações Pós-Incidente

| Ação | Responsável | Prazo |
|------|-------------|-------|
| Criar alarme CloudWatch para consumer lag > 5min | Eng. Dados | D+1 |
| Incluir teste de conectividade do pipeline em todo processo de change de SG | DevOps | D+2 |
| Atualizar runbook de manutenção do TimescaleDB com verificação do slot Debezium | Eng. Dados | D+3 |
| Heartbeat check: query no ClickHouse a cada 60s com alerta se lag > 120s | Eng. Dados | D+5 |
| Comunicar manutenções ao time de dados com 24h de antecedência | Processos | D+7 |

Melhorias técnicas para implementar:
- Health check no consumer que testa conexão com ClickHouse na inicialização e em runtime
- `auto.restart.interval.ms` no Kafka Connect para reinício automático de conectores com falha
- Dashboard de lag no Grafana com alerta por Slack quando lag > 2 minutos

---

## 6. Comunicação

### T+0 (06h47)
> **#alerts-sev1** — SEV-1 declarado. Dashboards Pix no ClickHouse com volume ZERO nas últimas 2h. TimescaleDB operacional. Investigando pipeline. Próxima atualização em 15 minutos.

### T+15min (07h02)
> Causa provável identificada: mudança de security group na madrugada bloqueou comunicação entre consumer e ClickHouse. Corrigindo. Times comercial e financeiro: dados devem normalizar em 10-20 minutos enquanto processamos o backlog.

### T+30min (07h17)
> Incidente resolvido. Causa raiz: regra de egress no SG `trio-pipeline-sg` não foi atualizada durante manutenção da madrugada, bloqueando porta 8123. Regra corrigida, backlog de 2h processado, dashboards normalizados às 07h15. RCA completo e ações preventivas serão compartilhados até D+2.

**Post-mortem (D+2):** documento com timeline, causa raiz, impacto, resolução e ações. Distribuir para: Time Comercial, Time Financeiro, Head de Cloud/Data, Tech Lead.
