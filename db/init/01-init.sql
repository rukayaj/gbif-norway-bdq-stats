SELECT 'CREATE DATABASE airflow'
WHERE NOT EXISTS (
    SELECT FROM pg_database WHERE datname = 'airflow'
)\gexec

SELECT 'CREATE DATABASE pipeline'
WHERE NOT EXISTS (
    SELECT FROM pg_database WHERE datname = 'pipeline'
)\gexec

\connect pipeline;

SELECT 'CREATE ROLE pipeline WITH LOGIN PASSWORD ''pipeline'''
WHERE NOT EXISTS (
    SELECT FROM pg_roles WHERE rolname = 'pipeline'
)\gexec

GRANT ALL PRIVILEGES ON DATABASE pipeline TO pipeline;

CREATE SCHEMA IF NOT EXISTS ingest AUTHORIZATION pipeline;
