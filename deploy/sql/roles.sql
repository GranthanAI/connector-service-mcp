-- connector_db and its two roles. Run once by a superuser (psql -f); migrations never create roles. Idempotent.
--   connector_migrator: DDL (Alembic runs as this role)
--   connector_app:      DML only (the API and the worker run as this role)
-- The passwords below are DEVELOPMENT placeholders. In production, create the roles with real secrets
-- (ALTER ROLE ... PASSWORD) and put them in MIGRATION_DATABASE_URL / DATABASE_URL; validate_production() refuses dev values.
SELECT 'CREATE DATABASE connector_db'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'connector_db')\gexec

DO $$
BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'connector_migrator') THEN
    CREATE ROLE connector_migrator LOGIN PASSWORD 'connector_migrator';
  END IF;
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'connector_app') THEN
    CREATE ROLE connector_app LOGIN PASSWORD 'connector_app';
  END IF;
END
$$;

GRANT CONNECT ON DATABASE connector_db TO connector_migrator, connector_app;
GRANT CREATE ON DATABASE connector_db TO connector_migrator;

\connect connector_db
-- Tables the migrator creates become usable by the runtime role automatically (DML only, no DDL).
GRANT USAGE ON SCHEMA public TO connector_app;
ALTER DEFAULT PRIVILEGES FOR ROLE connector_migrator IN SCHEMA public
  GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO connector_app;
ALTER DEFAULT PRIVILEGES FOR ROLE connector_migrator IN SCHEMA public
  GRANT USAGE, SELECT ON SEQUENCES TO connector_app;
GRANT CREATE ON SCHEMA public TO connector_migrator;
