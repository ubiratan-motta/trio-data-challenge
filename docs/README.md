# Documentação — Trio Data Challenge

Referências técnicas e guias de uso da plataforma de dados.

---

## Índice

- [Modelo de dados](data-model.md) — visão geral das tabelas em cada banco
- [Guia de queries](query-guide.md) — como executar e adaptar as queries do Desafio 1
- [Setup avançado](setup.md) — configurações opcionais e troubleshooting

---

## Estrutura do projeto

```
trio-data-challenge/
├── README.md                    ← setup e quick start
├── docker-compose.yml
├── init/                        ← scripts de inicialização Docker
│   ├── timescaledb/
│   ├── postgres-legado/
│   └── clickhouse/
├── desafio-1/                   ← Performance e Tuning
│   ├── schemas/                 ← DDL dos três bancos
│   ├── seed/                    ← geração de dados sintéticos
│   ├── queries/                 ← Q1-Q7 otimizadas
│   ├── REPORT.md                ← relatório técnico de decisões
│   └── migration-analysis.md   ← análise PostgreSQL → Aurora
├── desafio-2/                   ← Pipeline e Arquitetura
│   ├── pipeline/                ← consumer Kafka → ClickHouse
│   ├── diagrams/                ← diagrama arquitetural (Mermaid)
│   └── ADR.md                   ← Architecture Decision Record
├── desafio-3/                   ← Operação e Resiliência
│   ├── backup/                  ← backup.sh + restore.sh
│   ├── grafana/                 ← dashboards JSON
│   ├── runbook.md               ← storage crítico no TimescaleDB
│   └── incident-response.md    ← SEV-1 war room
└── docs/                        ← esta pasta
```
