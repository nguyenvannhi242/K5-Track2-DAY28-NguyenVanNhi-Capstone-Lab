#!/usr/bin/env bash
set -euo pipefail

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
  CREATE EXTENSION IF NOT EXISTS vector;

  -- Least-privilege roles
  DO \$\$
  BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'cdc') THEN
      CREATE ROLE cdc LOGIN REPLICATION PASSWORD '${CDC_PASSWORD}';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ingest') THEN
      CREATE ROLE ingest LOGIN PASSWORD '${INGEST_DB_PASSWORD}';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'agent_app') THEN
      CREATE ROLE agent_app LOGIN PASSWORD '${APP_DB_PASSWORD}';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'airflow') THEN
      CREATE ROLE airflow LOGIN PASSWORD '${AIRFLOW_DB_PASSWORD}';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'litellm') THEN
      CREATE ROLE litellm LOGIN PASSWORD '${LITELLM_DB_PASSWORD}';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'langfuse') THEN
      CREATE ROLE langfuse LOGIN PASSWORD '${LANGFUSE_DB_PASSWORD}';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'agent_state') THEN
      CREATE ROLE agent_state LOGIN PASSWORD '${AGENT_DB_PASSWORD}';
    END IF;
  END
  \$\$;
EOSQL

# Create databases idempotently
for db_spec in "capstone:${POSTGRES_USER}" "airflow:airflow" "litellm:litellm" "langfuse:langfuse" "agent:agent_state"; do
  db_name="${db_spec%%:*}"
  db_owner="${db_spec##*:}"
  exists=$(psql -tAc "SELECT 1 FROM pg_database WHERE datname='${db_name}'" --username "$POSTGRES_USER" --dbname "$POSTGRES_DB")
  if [ "$exists" != "1" ]; then
    psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
      -c "CREATE DATABASE \"${db_name}\" OWNER \"${db_owner}\";"
  fi
done

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "capstone" <<-EOSQL
  CREATE EXTENSION IF NOT EXISTS vector;

  CREATE SCHEMA IF NOT EXISTS crm;
  CREATE SCHEMA IF NOT EXISTS erp;
  CREATE SCHEMA IF NOT EXISTS serving;

  CREATE TABLE IF NOT EXISTS crm.accounts (
    id           text PRIMARY KEY,
    display_name text NOT NULL,
    region       text NOT NULL,
    segment      text NOT NULL CHECK (segment IN ('sme', 'mid', 'enterprise')),
    status       text NOT NULL CHECK (status IN ('active', 'paused', 'pending')),
    credit_vnd   bigint NOT NULL CHECK (credit_vnd >= 0),
    updated_at   timestamptz NOT NULL DEFAULT now()
  );

  CREATE TABLE IF NOT EXISTS erp.orders (
    id           text PRIMARY KEY,
    account_id   text NOT NULL REFERENCES crm.accounts(id) ON DELETE CASCADE,
    amount_vnd   bigint NOT NULL CHECK (amount_vnd >= 0),
    status       text NOT NULL CHECK (status IN ('draft', 'confirmed', 'paid')),
    updated_at   timestamptz NOT NULL DEFAULT now()
  );

  CREATE TABLE IF NOT EXISTS erp.credit_requests (
    id              text PRIMARY KEY,
    account_id      text NOT NULL REFERENCES crm.accounts(id) ON DELETE CASCADE,
    requested_vnd   bigint NOT NULL CHECK (requested_vnd > 0),
    reason          text NOT NULL,
    status          text NOT NULL CHECK (status IN ('submitted', 'approved', 'rejected')),
    idempotency_key text NOT NULL UNIQUE,
    updated_at      timestamptz NOT NULL DEFAULT now()
  );

  CREATE TABLE IF NOT EXISTS serving.account_features (
    account_id            text PRIMARY KEY,
    display_name          text NOT NULL,
    region                text NOT NULL,
    segment               text NOT NULL,
    status                text NOT NULL,
    credit_vnd            bigint NOT NULL,
    confirmed_order_count integer NOT NULL DEFAULT 0,
    confirmed_total_vnd   bigint NOT NULL DEFAULT 0,
    open_credit_requests  integer NOT NULL DEFAULT 0,
    gold_version          bigint NOT NULL,
    published_at          timestamptz NOT NULL DEFAULT now()
  );

  -- Full replica identity for clean Debezium delete/update payloads
  ALTER TABLE crm.accounts REPLICA IDENTITY FULL;
  ALTER TABLE erp.orders REPLICA IDENTITY FULL;
  ALTER TABLE erp.credit_requests REPLICA IDENTITY FULL;

  -- Debezium logical replication publication
  DO \$\$
  BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'day28_publication') THEN
      CREATE PUBLICATION day28_publication
        FOR TABLE crm.accounts, erp.orders, erp.credit_requests;
    END IF;
  END
  \$\$;

  -- Least-privilege grants
  REVOKE ALL ON SCHEMA public FROM PUBLIC;
  GRANT CONNECT ON DATABASE capstone TO cdc, ingest, agent_app;

  -- cdc: read-only on source tables (+ REPLICATION role attribute)
  GRANT USAGE ON SCHEMA crm, erp TO cdc;
  GRANT SELECT ON crm.accounts, erp.orders, erp.credit_requests TO cdc;

  -- ingest: read source, full write on serving.*
  GRANT USAGE ON SCHEMA crm, erp, serving TO ingest;
  GRANT SELECT ON crm.accounts, erp.orders, erp.credit_requests TO ingest;
  GRANT CREATE ON SCHEMA serving TO ingest;
  GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA serving TO ingest;

  -- agent_app: read CRM/ERP/serving, INSERT-only on erp.credit_requests
  GRANT USAGE ON SCHEMA crm, erp, serving TO agent_app;
  GRANT SELECT ON crm.accounts, erp.orders, erp.credit_requests, serving.account_features TO agent_app;
  GRANT INSERT ON erp.credit_requests TO agent_app;
EOSQL

echo "[pg-init] Initialized 5 databases, 7 roles, schemas, tables, and day28_publication."
