#!/bin/bash
# Runs once on first container start: creates the Dagster metadata database.
set -e
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
    SELECT 'CREATE DATABASE ${DAGSTER_PG_DB}'
    WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = '${DAGSTER_PG_DB}')\gexec
EOSQL
