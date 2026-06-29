-- =============================================================================
--  PostgreSQL Legado — Inicialização e Schema (Desafio 1, Parte B)
--
--  Sequência de execução (ordem alfabética):
--    00_init.sql  → extensões + schema + seed de referência
--    (tudo em um arquivo para simplificar o bootstrap do legado)
--
--  Representa o banco legado que suporta microsserviços de onboarding,
--  cadastro de parceiros e parametrização de instituições.
--  Candidato a migração para Aurora PostgreSQL (ver desafio-1/migration-analysis.md)
-- =============================================================================

CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS pg_trgm;  -- para busca por similaridade de texto

-- ---------------------------------------------------------------------------
--  Tabela: institutions
--  Cadastro de instituições financeiras parceiras (bancos, fintechs, IPs)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS institutions (
    id                      SERIAL        PRIMARY KEY,
    institution_code        CHAR(8)       NOT NULL UNIQUE,  -- ISPB do BACEN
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

CREATE INDEX IF NOT EXISTS idx_institutions_status      ON institutions (status);
CREATE INDEX IF NOT EXISTS idx_institutions_type        ON institutions (institution_type);
CREATE INDEX IF NOT EXISTS idx_institutions_name_trgm   ON institutions USING GIN (name gin_trgm_ops);

COMMENT ON TABLE  institutions IS 'Cadastro de instituições financeiras parceiras';
COMMENT ON COLUMN institutions.institution_code IS 'Código ISPB conforme BACEN — 8 dígitos com zeros à esquerda';

-- ---------------------------------------------------------------------------
--  Tabela: users
--  Titulares de contas (pessoas físicas e jurídicas)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS users (
    id              SERIAL       PRIMARY KEY,
    external_id     UUID         NOT NULL DEFAULT uuid_generate_v4() UNIQUE,
    document_type   VARCHAR(4)   NOT NULL CHECK (document_type IN ('CPF', 'CNPJ')),
    document        VARCHAR(14)  NOT NULL UNIQUE,  -- CPF (11) ou CNPJ (14), apenas dígitos
    full_name       VARCHAR(200) NOT NULL,
    email           VARCHAR(200),
    phone           VARCHAR(15),                   -- E.164 sem + (ex: 5511999990000)
    address         JSONB,
    kyc_status      VARCHAR(15)  NOT NULL DEFAULT 'pending'
                        CHECK (kyc_status IN ('pending', 'approved', 'rejected', 'review', 'expired')),
    kyc_approved_at TIMESTAMPTZ,
    risk_score      SMALLINT     CHECK (risk_score BETWEEN 0 AND 100),
    is_active       BOOLEAN      NOT NULL DEFAULT TRUE,
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_users_document     ON users (document);
CREATE INDEX IF NOT EXISTS idx_users_kyc_status   ON users (kyc_status) WHERE kyc_status != 'approved';
CREATE INDEX IF NOT EXISTS idx_users_active       ON users (is_active, created_at DESC) WHERE is_active = TRUE;
CREATE INDEX IF NOT EXISTS idx_users_email        ON users (email) WHERE email IS NOT NULL;

-- ---------------------------------------------------------------------------
--  Tabela: accounts
--  Contas dos usuários em cada instituição
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS accounts (
    id              SERIAL       PRIMARY KEY,
    external_id     UUID         NOT NULL DEFAULT uuid_generate_v4() UNIQUE,
    user_id         INTEGER      NOT NULL REFERENCES users (id) ON DELETE RESTRICT,
    institution_id  INTEGER      NOT NULL REFERENCES institutions (id) ON DELETE RESTRICT,
    account_number  VARCHAR(20)  NOT NULL,
    agency          VARCHAR(10),
    account_type    VARCHAR(10)  NOT NULL DEFAULT 'checking'
                        CHECK (account_type IN ('checking', 'savings', 'payment', 'escrow')),
    currency        CHAR(3)      NOT NULL DEFAULT 'BRL',
    status          VARCHAR(10)  NOT NULL DEFAULT 'active'
                        CHECK (status IN ('active', 'inactive', 'blocked', 'closed')),
    daily_limit     NUMERIC(15,2) NOT NULL DEFAULT 10000.00,
    monthly_limit   NUMERIC(15,2) NOT NULL DEFAULT 100000.00,
    pix_key         VARCHAR(150),
    pix_key_type    VARCHAR(10)  CHECK (pix_key_type IN ('cpf', 'cnpj', 'email', 'phone', 'evp')),
    opened_at       TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    closed_at       TIMESTAMPTZ,
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    CONSTRAINT accounts_number_institution_uq UNIQUE (account_number, institution_id)
);

CREATE INDEX IF NOT EXISTS idx_accounts_user_id       ON accounts (user_id);
CREATE INDEX IF NOT EXISTS idx_accounts_institution   ON accounts (institution_id, status);
CREATE INDEX IF NOT EXISTS idx_accounts_status        ON accounts (status) WHERE status = 'active';
CREATE INDEX IF NOT EXISTS idx_accounts_pix_key       ON accounts (pix_key) WHERE pix_key IS NOT NULL;

-- ---------------------------------------------------------------------------
--  Tabela: institution_parameters
--  Parâmetros de configuração por instituição (key-value store com versionamento)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS institution_parameters (
    id               SERIAL       PRIMARY KEY,
    institution_id   INTEGER      NOT NULL REFERENCES institutions (id) ON DELETE CASCADE,
    parameter_key    VARCHAR(100) NOT NULL,
    parameter_value  TEXT         NOT NULL,
    value_type       VARCHAR(10)  NOT NULL DEFAULT 'string'
                         CHECK (value_type IN ('string', 'integer', 'decimal', 'boolean', 'json')),
    is_sensitive     BOOLEAN      NOT NULL DEFAULT FALSE,
    description      VARCHAR(500),
    effective_from   TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    effective_until  TIMESTAMPTZ,
    created_by       VARCHAR(100) NOT NULL DEFAULT 'system',
    created_at       TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at       TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    CONSTRAINT institution_params_uq UNIQUE (institution_id, parameter_key, effective_from)
);

-- Índice parcial apenas para parâmetros sem validade definida (NOW() não é IMMUTABLE)
CREATE INDEX IF NOT EXISTS idx_inst_params_lookup
    ON institution_parameters (institution_id, parameter_key, effective_from DESC)
    WHERE effective_until IS NULL;

-- Índice complementar para parâmetros com validade futura (sem predicado dinâmico)
CREATE INDEX IF NOT EXISTS idx_inst_params_with_expiry
    ON institution_parameters (institution_id, parameter_key, effective_until)
    WHERE effective_until IS NOT NULL;

-- ---------------------------------------------------------------------------
--  Trigger: atualiza updated_at automaticamente
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION set_updated_at()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$;

CREATE TRIGGER trg_institutions_updated_at
    BEFORE UPDATE ON institutions
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

CREATE TRIGGER trg_users_updated_at
    BEFORE UPDATE ON users
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

CREATE TRIGGER trg_accounts_updated_at
    BEFORE UPDATE ON accounts
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

CREATE TRIGGER trg_institution_parameters_updated_at
    BEFORE UPDATE ON institution_parameters
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

-- ---------------------------------------------------------------------------
--  Publicação para Debezium CDC (dados de referência → ClickHouse Dictionaries)
--  Nota: CREATE PUBLICATION IF NOT EXISTS só existe no PG17+; DO block para PG16
-- ---------------------------------------------------------------------------
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'debezium_legado_pub') THEN
        EXECUTE 'CREATE PUBLICATION debezium_legado_pub FOR TABLE institutions, users, accounts';
    END IF;
END
$$;

-- ---------------------------------------------------------------------------
--  Seed: Instituições financeiras reais (ISPB BACEN)
--  Usadas como dados de referência para os Dictionaries do ClickHouse
-- ---------------------------------------------------------------------------
INSERT INTO institutions (institution_code, ispb, name, short_name, cnpj, institution_type, supports_pix, supports_ted, supports_boleto, settlement_window_hours) VALUES
('00000000', '00000000', 'Banco do Brasil S.A.',                    'BB',           '00000000000191', 'bank',                TRUE, TRUE, TRUE,  4),
('60746948', '60746948', 'Banco Bradesco S.A.',                     'Bradesco',     '60746948000112', 'bank',                TRUE, TRUE, TRUE,  4),
('60701190', '60701190', 'Itaú Unibanco S.A.',                      'Itaú',         '60701190000104', 'bank',                TRUE, TRUE, TRUE,  4),
('90400888', '90400888', 'Banco Santander (Brasil) S.A.',           'Santander',    '90400888000142', 'bank',                TRUE, TRUE, TRUE,  4),
('33172537', '33172537', 'Caixa Econômica Federal',                 'Caixa',        '00360305000104', 'bank',                TRUE, TRUE, TRUE,  6),
('18236120', '18236120', 'Nu Pagamentos S.A. - Nubank',             'Nubank',       '18236120000158', 'payment_institution', TRUE, FALSE, FALSE, 2),
('13140088', '13140088', 'Banco Inter S.A.',                        'Inter',        '00416968000101', 'bank',                TRUE, TRUE, TRUE,  4),
('10573521', '10573521', 'PagSeguro Internet S.A.',                  'PagBank',      '08561701000101', 'payment_institution', TRUE, FALSE, FALSE, 2),
('32997490', '32997490', 'Pix Force Instituição de Pagamento',      'PixForce',     '32997490000134', 'payment_institution', TRUE, FALSE, FALSE, 1),
('26264220', '26264220', 'Banco Neon S.A.',                         'Neon',         '20855875000182', 'bank',                TRUE, TRUE, FALSE, 4),
('21018182', '21018182', 'Banco Votorantim S.A.',                   'BV',           '59588111000103', 'bank',                TRUE, TRUE, FALSE, 8),
('07679404', '07679404', 'Banco BTG Pactual S.A.',                  'BTG',          '30306294000145', 'bank',                TRUE, TRUE, FALSE, 8),
('58616418', '58616418', 'Banco XP S.A.',                           'XP',           '33264668000117', 'bank',                TRUE, TRUE, FALSE, 8),
('00795423', '00795423', 'Banco de Brasília S.A. - BRB',            'BRB',          '00000208000100', 'bank',                TRUE, TRUE, TRUE,  8),
('04902979', '04902979', 'Banco da Amazônia S.A. - BASA',           'BASA',         '04902979000144', 'bank',                TRUE, TRUE, FALSE, 24),
('71027866', '71027866', 'Banco Crefisa S.A.',                      'Crefisa',      '60850229000110', 'bank',                TRUE, FALSE, FALSE, 24),
('65303001', '65303001', 'Banco Rendimento S.A.',                   'Rendimento',   '68900810000138', 'bank',                TRUE, TRUE, FALSE, 8),
('92894922', '92894922', 'Banco Original S.A.',                     'Original',     '92894922000108', 'bank',                TRUE, TRUE, FALSE, 8),
('68900810', '68900810', 'Trio Instituição de Pagamento S.A.',      'Trio',         '12345678000195', 'payment_institution', TRUE, TRUE, TRUE,  1),
('00360305', '00360305', 'Banco do Nordeste do Brasil S.A. - BNB',  'BNB',          '07237373000120', 'bank',                TRUE, TRUE, FALSE, 24)
ON CONFLICT (institution_code) DO NOTHING;

INSERT INTO institution_parameters (institution_id, parameter_key, parameter_value, value_type, description, created_by)
SELECT id, 'max_pix_per_transaction', '500000.00', 'decimal', 'Valor máximo por transação Pix (R$)', 'seed'
FROM institutions WHERE status = 'active'
ON CONFLICT DO NOTHING;

INSERT INTO institution_parameters (institution_id, parameter_key, parameter_value, value_type, description, created_by)
SELECT id, 'requires_2fa_above', '10000.00', 'decimal', 'Requer 2FA para transações acima deste valor (R$)', 'seed'
FROM institutions WHERE status = 'active'
ON CONFLICT DO NOTHING;
