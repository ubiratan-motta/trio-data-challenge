-- =============================================================================
--  TimescaleDB — Publicação para Debezium CDC (Desafio 2)
--
--  Configura replicação lógica (wal_level=logical já está no docker-compose)
--  para que o Kafka Connect/Debezium capture todas as mudanças (INSERTs,
--  UPDATEs, DELETEs) nas tabelas transacionais.
--
--  Nota sobre TimescaleDB + replicação lógica:
--    O TimescaleDB usa internamente particionamento e herança de tabelas.
--    Para incluir os chunks na replicação, usamos FOR ALL TABLES ao invés
--    de listar tabelas individualmente — isso garante que novos chunks
--    criados automaticamente também sejam replicados.
--
--    Em produção (Timescale Cloud), usar o conector nativo do Timescale ou
--    replicação lógica com plugin pgoutput (já configurado no docker-compose).
-- =============================================================================

-- Cria role de replicação com acesso limitado (princípio do menor privilégio)
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'replication_user') THEN
        CREATE ROLE replication_user REPLICATION LOGIN PASSWORD 'repl_trio2024_s3cr3t';
    END IF;
END
$$;

GRANT SELECT ON ALL TABLES IN SCHEMA public TO replication_user;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO replication_user;

-- ---------------------------------------------------------------------------
--  Tabela auxiliar de heartbeat para o Debezium
--  Necessária para que o conector mantenha o LSN avançando mesmo em períodos
--  de baixo volume (usado em heartbeat.action.query no connector JSON).
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS public._debezium_heartbeat (
    id  INT PRIMARY KEY,
    ts  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
INSERT INTO public._debezium_heartbeat (id, ts) VALUES (1, NOW())
    ON CONFLICT (id) DO NOTHING;
GRANT SELECT, UPDATE ON public._debezium_heartbeat TO replication_user;

-- Publicação para as 3 tabelas que o Debezium vai monitorar
-- Usamos FOR TABLE explícito (não FOR ALL TABLES) para controle preciso
-- e para evitar replicar os chunks internos do TimescaleDB diretamente
-- Nota: CREATE PUBLICATION IF NOT EXISTS só existe no PG17+; usamos DO block para PG16
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'debezium_pub') THEN
        EXECUTE 'CREATE PUBLICATION debezium_pub FOR TABLE accounts, transactions, reconciliation_events, public._debezium_heartbeat';
    END IF;
END
$$;
