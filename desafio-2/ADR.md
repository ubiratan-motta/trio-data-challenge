# ADR-001 — Pipeline de Dados Trio

**Status:** Aceito  
**Data:** 2026-06-19

---

## Contexto

A plataforma precisa sincronizar dados do TimescaleDB (fonte de verdade operacional) para o ClickHouse (analytics) com baixa latência e sem duplicar dados. Além disso, os dados de referência do PostgreSQL legado (instituições, contas) precisam alimentar os Dictionaries do ClickHouse.

**Requisitos que moldaram a decisão:**
- Latência de propagação < 30 segundos (eventual consistency é ok para analytics)
- Suportar picos de 10K+ eventos/segundo
- Re-execução não pode gerar duplicatas
- Uma falha em um componente não pode parar tudo para sempre

---

## Decisão: CDC com Debezium + Kafka

Avaliamos três abordagens antes de escolher.

### Alternativa 1 — ETL batch periódico

Simples de implementar, sem infra adicional. O problema é a latência de minutos ou horas, o risco de perder updates entre batches, e o fato de que um `SELECT` nunca vê `DELETE`s. Descartado: incompatível com dashboards de operações em tempo real e painel de reconciliação intraday.

### Alternativa 2 — Replicação lógica nativa PostgreSQL

Sem serviços extras, mais simples operacionalmente. Mas implementar o protocolo de replicação lógica manualmente para rotear para múltiplos destinos é complexo. Não tem DLQ nativo nem boa visibilidade de lag de consumo. Descartado: a complexidade não compensa para este caso.

### Alternativa 3 — CDC com Debezium + Kafka (escolhida)

O Debezium lê o WAL do PostgreSQL com impacto mínimo no banco de produção. O Kafka separa quem produz eventos (Debezium) de quem consome (o writer para o ClickHouse), o que absorve backpressure naturalmente. Tem DLQ nativo, boa visibilidade de lag via consumer groups, e em produção AWS basta substituir o broker por MSK.

As desvantagens são reais: mais componentes para operar (Kafka + Kafka Connect), curva de aprendizado, e ~1.2 GB de RAM adicionais no compose. Mas os benefícios para o caso de uso superam os custos.

### Como escalar se o volume 10x?

| Componente | Ação |
|---|---|
| Kafka | Aumentar partições (de 3 para 12) — sem downtime |
| Debezium | Adicionar segundo conector para outros schemas |
| Consumer Python | Stateless — adicionar instâncias no mesmo consumer group |
| ClickHouse | Sharding ou ClickHouse Cloud com auto-scaling |
| TimescaleDB | Réplicas de leitura no Timescale Cloud para o CDC |

### Tratamento de Mutações (pending → settled)

Transações mudam de status ao longo do tempo. O Debezium captura cada `UPDATE` no TimescaleDB como um evento com `__op=u` e o consumer insere um novo registro com o mesmo `id` mas `_updated_at` mais recente. O background merge do ClickHouse descarta a versão antiga. Para leituras que precisam do estado mais atual imediatamente: `SELECT ... FINAL`.

### Legado PostgreSQL / Aurora

O legado tem dados de referência (instituições, contas) que alimentam os Dictionaries do ClickHouse. Esse pipeline secundário faz refresh a cada 5-10 minutos — dados de referência mudam raramente.

Migração para Aurora não muda nada no pipeline: Aurora é PostgreSQL-compatível, o conector Debezium funciona sem alteração. O que muda é só endpoint, porta e credenciais — tudo em variáveis de ambiente.

### Mapeamento para serviços AWS

```
Timescale Cloud → WAL → Kafka Connect (MSK Connect ou ECS Fargate)
                      → MSK
                      → Consumer (ECS Fargate, auto-scaling por consumer lag)
                      → ClickHouse (EC2 ou ClickHouse Cloud)
                      → Grafana (Grafana Cloud ou ECS)

Aurora PostgreSQL → mesmo caminho via Debezium → ClickHouse Dictionaries

Backups → S3 (Standard 30d → IA 90d → Glacier 1 ano)
Métricas → CloudWatch + Prometheus/Grafana
Alertas → CloudWatch Alarms → SNS → PagerDuty/Slack
```

---

## Consequências

Positivas: arquitetura event-driven facilita adicionar novos consumers no futuro (data lake S3, busca). Kafka como buffer absorve picos sem pressionar o ClickHouse. Eventos ficam no Kafka por 7 dias — reprocessamento possível sem replicar dados.

Negativas: mais componentes para operar e monitorar. Dados no ClickHouse podem estar até 30s atrasados em relação ao TimescaleDB. Durante manutenção do Kafka, o pipeline para — mitigado com MSK Multi-AZ em produção.

---

## O que ainda vale revisar
- Se o número de tópicos crescer muito (> 20), Schema Registry com Avro vai fazer falta
- Para processamento mais rico (janelas deslizantes, joins temporais), Apache Flink é o próximo passo
