# PostgreSQL Legado — Análise de Evolução

---

## Situação atual

O `trio_legado` (PostgreSQL 16) roda cadastro de parceiros, onboarding de usuários e parametrização de instituições. Volume atual baixo (< 500K registros), mas o crescimento de parceiros deve dobrar isso nos próximos 18 meses.

Os problemas que mais preocupam:
- Infraestrutura self-managed: patch, backup e HA são todos manuais
- Sem failover automático — qualquer manutenção gera downtime
- `pg_bloat` crescendo em `institution_parameters` e `accounts` (tabelas de alta rotatividade)
- Sem connection pooling — picos de conexões esgotam o `max_connections=100`

---

## Opções avaliadas

### Opção 1 — PostgreSQL on-premise / EC2

| Critério | Avaliação |
|---|---|
| Custo | Menor custo direto se EC2 já está provisionado |
| Performance | Depende do sizing manual |
| Alta Disponibilidade | Requer configurar streaming replication + failover (Patroni/Repmgr) manualmente |
| Overhead Operacional | Alto — patches de OS, upgrades de PG, backups, monitoring |
| Escalabilidade | Manual (resize EC2, EBS) |

Descartado para ambiente financeiro de missão crítica. O overhead operacional consome tempo de engenharia que deveria estar em produto.

---

### Opção 2 — RDS for PostgreSQL

| Critério | Avaliação |
|---|---|
| Custo | Médio (~30-40% acima do EC2 equivalente) |
| Performance | Boa; IOPS provisionado disponível |
| Alta Disponibilidade | Multi-AZ com failover automático < 60s |
| Overhead Operacional | Baixo — patches automáticos, backups gerenciados |
| Escalabilidade | Vertical (resize instance), read replicas |

---

### Opção 3 — Aurora PostgreSQL (recomendada)

| Critério | Avaliação |
|---|---|
| Custo | 15-20% acima do RDS standard; justificado pela performance |
| Performance | 3x mais rápido que MySQL RDS equivalente; storage distribuído de 6 cópias |
| Alta Disponibilidade | Failover automático < 30s; até 15 read replicas |
| Overhead Operacional | Mínimo — serverless v2 escala automaticamente |
| Escalabilidade | Aurora Serverless v2: escala automático de 0.5 a 128 ACUs |
| PITR | Point-in-time recovery até 35 dias |
| Compatibilidade | PostgreSQL-compatible — sem mudança de driver ou queries |

---

## Recomendação: Migrar para Aurora PostgreSQL Serverless v2

## Recomendação: Aurora PostgreSQL Serverless v2

O legado não tem workload de séries temporais — é dado mestre (instituições, contas, parâmetros). Aurora Serverless v2 elimina o sizing manual, escala automático de 0.5 a 128 ACUs, failover < 30s, PITR de 35 dias, e zero mudança no código porque é 100% compatível com `psycopg2`. O custo fica ~15-20% acima do RDS padrão — justificado pela redução de overhead operacional.

### Migração sem downtime

**D-14 — Preparação**
- Criar instância Aurora na mesma VPC
- Validar extensões (`pg_stat_statements`, `uuid-ossp`, `pg_trgm`) e versão do PG
- Configurar credenciais no Secrets Manager
- Testar aplicações em staging apontando para Aurora

**D-7 — Migração inicial**
- AWS DMS com full load + CDC contínuo
- DMS lê via logical replication do PostgreSQL e escreve no Aurora
- Neste ponto o PostgreSQL é ainda a fonte primária

**D-day (janela 02h-04h) — Switchover**
1. Pausar escrita (feature flag ou manutenção programada)
2. Aguardar lag do DMS zerar — monitorar `AppliedLatency` no CloudWatch
3. Atualizar variáveis de ambiente para apontar para Aurora
4. Reabilitar escrita e validar: contagem de registros, queries de checagem, logs de erro

**D+7 — Estabilização**
- Manter PostgreSQL em stand-by por 7 dias antes de descomissionar
- Só depois disso encerrar o DMS e o banco original

### Rollback

Se aparecer problema, reaponta a variável de ambiente para o PostgreSQL original em menos de 5 minutos. Por segurança, manter o DMS replicando também em sentido inverso (Aurora → PG) por 24h após o switchover.

### Riscos conhecidos

DMS não suporta todos os tipos avançados do PostgreSQL (ex: arrays de JSONB aninhado) — testar com `aws dms test-connection` antes. A tabela `institution_parameters` tem `UNIQUE(institution_id, parameter_key, effective_from)` que pode gerar conflito no bulk load — tratar com `ON CONFLICT DO NOTHING` durante a fase DMS.
