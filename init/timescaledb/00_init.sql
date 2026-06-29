-- =============================================================================
--  TimescaleDB — Inicialização: extensões
--  Executado automaticamente na criação do container (ordem alfabética).
--  Sequência:
--    00_init.sql        → extensões base
--    01_schema.sql      → tabelas, hypertable, índices
--    02_policies.sql    → continuous aggregates, compressão, retenção
--    03_replication.sql → publicação para Debezium CDC
-- =============================================================================

CREATE EXTENSION IF NOT EXISTS timescaledb CASCADE;
-- timescaledb_toolkit (percentile_agg, time_weight etc.) — disponível apenas em
-- algumas builds da imagem HA. Instalado de forma opcional para não bloquear init.
DO $$
BEGIN
    CREATE EXTENSION IF NOT EXISTS timescaledb_toolkit;
EXCEPTION WHEN OTHERS THEN
    RAISE NOTICE 'timescaledb_toolkit não disponível nesta build — percentile_agg não será usado nos CAGGs.';
END
$$;
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
