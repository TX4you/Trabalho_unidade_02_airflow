#!/bin/sh
# Inicialização idempotente do banco de dados isolado de negócio (marketplace).
# Executado automaticamente pelo entrypoint oficial do PostgreSQL na primeira subida.
# Envolvido em subshell para funcionar tanto via execução direta quanto via source.
(
    set -eu

    MP_DB="${MARKETPLACE_DB:-marketplace}"
    MP_USER="${MARKETPLACE_USER:-marketplace_user}"
    MP_PASS="${MARKETPLACE_PASSWORD:-change_me_marketplace_password}"

    psql -v ON_ERROR_STOP=1 --username "${POSTGRES_USER}" --dbname "${POSTGRES_DB}" \
        -v mp_db="${MP_DB}" \
        -v mp_user="${MP_USER}" \
        -v mp_pass="${MP_PASS}" <<'EOSQL'
SELECT format('CREATE ROLE %I LOGIN PASSWORD %L', :'mp_user', :'mp_pass')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'mp_user')
\gexec

SELECT format('CREATE DATABASE %I OWNER %I', :'mp_db', :'mp_user')
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = :'mp_db')
\gexec
EOSQL

    psql -v ON_ERROR_STOP=1 --username "${POSTGRES_USER}" --dbname "${MP_DB}" \
        -v mp_user="${MP_USER}" <<'EOSQL'
CREATE TABLE IF NOT EXISTS users (
    id INTEGER PRIMARY KEY,
    email VARCHAR(255) NOT NULL,
    username VARCHAR(100) NOT NULL,
    firstname VARCHAR(100),
    lastname VARCHAR(100),
    phone VARCHAR(50),
    city VARCHAR(100),
    street VARCHAR(200),
    street_number INTEGER,
    zipcode VARCHAR(30),
    geo_lat VARCHAR(50),
    geo_long VARCHAR(50),
    raw_payload JSONB,
    last_dag_run_id VARCHAR(250) NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    -- Correção arquitetural #8: proíbe persistência de senhas inclusive no raw_payload.
    CONSTRAINT chk_users_no_password_in_payload
        CHECK (raw_payload IS NULL OR NOT (raw_payload ? 'password'))
);

CREATE TABLE IF NOT EXISTS products (
    id INTEGER PRIMARY KEY,
    title TEXT NOT NULL,
    price NUMERIC(12, 2) NOT NULL,
    description TEXT,
    category VARCHAR(150),
    image_url TEXT,
    rating_rate NUMERIC(4, 2),
    rating_count INTEGER,
    raw_payload JSONB,
    last_dag_run_id VARCHAR(250) NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS carts (
    id INTEGER PRIMARY KEY,
    user_id INTEGER NOT NULL,
    cart_date TIMESTAMPTZ NOT NULL,
    raw_payload JSONB,
    last_dag_run_id VARCHAR(250) NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS cart_items (
    cart_id INTEGER NOT NULL REFERENCES carts (id) ON DELETE CASCADE,
    product_id INTEGER NOT NULL,
    quantity INTEGER NOT NULL,
    last_dag_run_id VARCHAR(250) NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (cart_id, product_id)
);

CREATE TABLE IF NOT EXISTS ingestion_control (
    id BIGSERIAL PRIMARY KEY,
    dag_run_id VARCHAR(250) NOT NULL,
    entity VARCHAR(50) NOT NULL,
    records_fetched INTEGER NOT NULL,
    records_persisted INTEGER NOT NULL,
    status VARCHAR(30) NOT NULL,
    executed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_ingestion_control_run_entity UNIQUE (dag_run_id, entity)
);

CREATE INDEX IF NOT EXISTS idx_carts_user_id ON carts (user_id);
CREATE INDEX IF NOT EXISTS idx_cart_items_product_id ON cart_items (product_id);
CREATE INDEX IF NOT EXISTS idx_ingestion_control_dag_run_id ON ingestion_control (dag_run_id);

SELECT format('ALTER TABLE users OWNER TO %I', :'mp_user') \gexec
SELECT format('ALTER TABLE products OWNER TO %I', :'mp_user') \gexec
SELECT format('ALTER TABLE carts OWNER TO %I', :'mp_user') \gexec
SELECT format('ALTER TABLE cart_items OWNER TO %I', :'mp_user') \gexec
SELECT format('ALTER TABLE ingestion_control OWNER TO %I', :'mp_user') \gexec
SELECT format('GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO %I', :'mp_user') \gexec
SELECT format('GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO %I', :'mp_user') \gexec
EOSQL
)

