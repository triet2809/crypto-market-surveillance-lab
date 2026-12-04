#!/bin/bash
# Runs once, when the TimescaleDB volume is empty (docker-entrypoint-initdb.d).
#
# Least-privilege layout:
#   POSTGRES_USER    superuser   — init/admin only, never used by apps
#   APP_DB_USER      read/write  — owns schema `market`; used by the Java services
#   GRAFANA_DB_USER  read-only   — SELECT on `market`; used by Grafana dashboards
#
# Tables themselves are created later by Flyway migrations in the services (Phase 1),
# so the schema evolves with versioned, reviewable SQL instead of this one-shot script.
set -e

psql -v ON_ERROR_STOP=1 \
  --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
  -v db="$POSTGRES_DB" \
  -v app_user="$APP_DB_USER" -v app_pass="$APP_DB_PASSWORD" \
  -v ro_user="$GRAFANA_DB_USER" -v ro_pass="$GRAFANA_DB_PASSWORD" <<'EOSQL'
CREATE EXTENSION IF NOT EXISTS timescaledb;

CREATE ROLE :"app_user" LOGIN PASSWORD :'app_pass';
CREATE ROLE :"ro_user"  LOGIN PASSWORD :'ro_pass';

-- Nobody but the owner may create objects in `public`.
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
REVOKE ALL ON DATABASE :"db" FROM PUBLIC;
GRANT CONNECT ON DATABASE :"db" TO :"app_user", :"ro_user";

CREATE SCHEMA market AUTHORIZATION :"app_user";
GRANT USAGE ON SCHEMA market TO :"ro_user";

-- Anything the app role creates in `market` later is automatically readable by Grafana.
ALTER DEFAULT PRIVILEGES FOR ROLE :"app_user" IN SCHEMA market
  GRANT SELECT ON TABLES TO :"ro_user";

-- Grafana role: read-only at the session level too, and can't run away with a query.
ALTER ROLE :"ro_user" SET default_transaction_read_only = on;
ALTER ROLE :"ro_user" SET statement_timeout = '30s';
ALTER ROLE :"ro_user" SET search_path = market, public;
ALTER ROLE :"app_user" SET search_path = market, public;
EOSQL
