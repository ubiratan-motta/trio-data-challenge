-- =============================================================================
--  PostgreSQL Legado — Schema
--  Desafio 1, Parte B
--
--  Tabelas:
--    institutions           → cadastro de instituições financeiras parceiras (ISPB BACEN)
--    users                  → titulares de contas (PF e PJ)
--    accounts               → contas vinculadas a usuários e instituições
--    institution_parameters → configurações versionadas por instituição (key-value)
--
--  Nota: este arquivo contém o DDL puro para referência.
--  O script de inicialização Docker (com seed de 20 instituições reais)
--  está em init/postgres-legado/00_init.sql.
-- =============================================================================

-- Extensões requeridas
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS pg_trgm;

-- ---------------------------------------------------------------------------
--  institutions
--  Dados de referência para os Dictionaries do ClickHouse.
--  Populada com ISPBs reais do BACEN via seed.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS institutions (
    id                      SERIAL        PRIMARY KEY,
    institution_code        CHAR(8)       NOT NULL UNIQUE,  -- ISPB BACEN (8 dígitos)
    ispb                    CHAR(8)       NOT NULL UNIQUE,
    name                    VARCHAR(100)  NOT NULL,
    short_name              VARCHAR(30),
    cnpj                    CHAR(14)      NOT NULL UNIQUE,
    institution_type        VARCHAR(25)   NOT NULL DEFAULT 'bank'
                                CHECK (institution_type IN ('bank', 'payment_institution', 'fintech', 'cooperative')),
    status                  VARCHAR(10)   NOT NULL DEFAULT 'active'
                                CHECK (status IN ('active', 'inactive', 'suspended', 'blocked')),
    max_daily_volume        NUMERIC(18,2) DEFAULT 10000000.00,
    settlement_window_hours INTEGER       NOT NULL DEFAULT 24,
    supports_pix            BOOLEAN       NOT NULL DEFAULT TRUE,
    supports_ted            BOOLEAN       NOT NULL DEFAULT TRUE,
    supports_boleto         BOOLEAN       NOT NULL DEFAULT FALSE,
    api_endpoint            VARCHAR(200),
    api_version             VARCHAR(10)   DEFAULT 'v1',
    onboarded_at            TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
    created_at              TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
    updated_at              TIMESTAMPTZ   NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_institutions_status    ON institutions (status);
CREATE INDEX IF NOT EXISTS idx_institutions_type      ON institutions (institution_type);
CREATE INDEX IF NOT EXISTS idx_institutions_name_trgm ON institutions USING GIN (name gin_trgm_ops);

-- ---------------------------------------------------------------------------
--  users
--  Titulares de contas (pessoas físicas e jurídicas).
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS users (
    id              SERIAL       PRIMARY KEY,
    external_id     UUID         NOT NULL DEFAULT uuid_generate_v4() UNIQUE,
    document_type   VARCHAR(4)   NOT NULL CHECK (document_type IN ('CPF', 'CNPJ')),
    document        VARCHAR(14)  NOT NULL UNIQUE,    -- somente dígitos
    full_name       VARCHAR(200) NOT NULL,
    email           VARCHAR(200),
    phone           VARCHAR(15),                     -- E.164 sem +
    address         JSONB,
    kyc_status      VARCHAR(15)  NOT NULL DEFAULT 'pending'
                        CHECK (kyc_status IN ('pending', 'approved', 'rejected', 'review', 'expired')),
    kyc_approved_at TIMESTAMPTZ,
    risk_score      SMALLINT     CHECK (risk_score BETWEEN 0 AND 100),
    is_active       BOOLEAN      NOT NULL DEFAULT TRUE,
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_users_document   ON users (document);
CREATE INDEX IF NOT EXISTS idx_users_kyc_status ON users (kyc_status) WHERE kyc_status != 'approved';
CREATE INDEX IF NOT EXISTS idx_users_active     ON users (is_active, created_at DESC) WHERE is_active = TRUE;
CREATE INDEX IF NOT EXISTS idx_users_email      ON users (email) WHERE email IS NOT NULL;

-- ---------------------------------------------------------------------------
--  accounts
--  Contas dos usuários em cada instituição.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS accounts (
    id              SERIAL        PRIMARY KEY,
    external_id     UUID          NOT NULL DEFAULT uuid_generate_v4() UNIQUE,
    user_id         INTEGER       NOT NULL REFERENCES users (id) ON DELETE RESTRICT,
    institution_id  INTEGER       NOT NULL REFERENCES institutions (id) ON DELETE RESTRICT,
    account_number  VARCHAR(20)   NOT NULL,
    agency          VARCHAR(10),
    account_type    VARCHAR(10)   NOT NULL DEFAULT 'checking'
                        CHECK (account_type IN ('checking', 'savings', 'payment', 'escrow')),
    currency        CHAR(3)       NOT NULL DEFAULT 'BRL',
    status          VARCHAR(10)   NOT NULL DEFAULT 'active'
                        CHECK (status IN ('active', 'inactive', 'blocked', 'closed')),
    daily_limit     NUMERIC(15,2) NOT NULL DEFAULT 10000.00,
    monthly_limit   NUMERIC(15,2) NOT NULL DEFAULT 100000.00,
    pix_key         VARCHAR(150),
    pix_key_type    VARCHAR(10)   CHECK (pix_key_type IN ('cpf', 'cnpj', 'email', 'phone', 'evp')),
    opened_at       TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
    closed_at       TIMESTAMPTZ,
    created_at      TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
    CONSTRAINT accounts_number_institution_uq UNIQUE (account_number, institution_id)
);

CREATE INDEX IF NOT EXISTS idx_accounts_user_id     ON accounts (user_id);
CREATE INDEX IF NOT EXISTS idx_accounts_institution ON accounts (institution_id, status);
CREATE INDEX IF NOT EXISTS idx_accounts_status      ON accounts (status) WHERE status = 'active';
CREATE INDEX IF NOT EXISTS idx_accounts_pix_key     ON accounts (pix_key) WHERE pix_key IS NOT NULL;

-- ---------------------------------------------------------------------------
--  institution_parameters
--  Configurações por instituição, versionadas por effective_from.
--  Padrão key-value com tipo de dado explícito para validação na aplicação.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS institution_parameters (
    id               SERIAL        PRIMARY KEY,
    institution_id   INTEGER       NOT NULL REFERENCES institutions (id) ON DELETE CASCADE,
    parameter_key    VARCHAR(100)  NOT NULL,
    parameter_value  TEXT          NOT NULL,
    value_type       VARCHAR(10)   NOT NULL DEFAULT 'string'
                         CHECK (value_type IN ('string', 'integer', 'decimal', 'boolean', 'json')),
    is_sensitive     BOOLEAN       NOT NULL DEFAULT FALSE,
    description      VARCHAR(500),
    effective_from   TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
    effective_until  TIMESTAMPTZ,
    created_by       VARCHAR(100)  NOT NULL DEFAULT 'system',
    created_at       TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
    updated_at       TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
    CONSTRAINT institution_params_uq UNIQUE (institution_id, parameter_key, effective_from)
);

-- Parâmetros sem validade definida (caso mais comum)
CREATE INDEX IF NOT EXISTS idx_inst_params_lookup
    ON institution_parameters (institution_id, parameter_key, effective_from DESC)
    WHERE effective_until IS NULL;

-- Parâmetros com validade futura
CREATE INDEX IF NOT EXISTS idx_inst_params_with_expiry
    ON institution_parameters (institution_id, parameter_key, effective_until)
    WHERE effective_until IS NOT NULL;

-- ---------------------------------------------------------------------------
--  Triggers: atualiza updated_at automaticamente
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION set_updated_at()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$;

CREATE TRIGGER trg_institutions_updated_at
    BEFORE UPDATE ON institutions FOR EACH ROW EXECUTE FUNCTION set_updated_at();
CREATE TRIGGER trg_users_updated_at
    BEFORE UPDATE ON users FOR EACH ROW EXECUTE FUNCTION set_updated_at();
CREATE TRIGGER trg_accounts_updated_at
    BEFORE UPDATE ON accounts FOR EACH ROW EXECUTE FUNCTION set_updated_at();
CREATE TRIGGER trg_institution_parameters_updated_at
    BEFORE UPDATE ON institution_parameters FOR EACH ROW EXECUTE FUNCTION set_updated_at();

-- ---------------------------------------------------------------------------
--  Publicação Debezium (CDC → ClickHouse Dictionaries)
-- ---------------------------------------------------------------------------
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'debezium_legado_pub') THEN
        EXECUTE 'CREATE PUBLICATION debezium_legado_pub FOR TABLE institutions, users, accounts';
    END IF;
END
$$;
