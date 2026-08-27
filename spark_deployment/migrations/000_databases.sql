-- 000_databases.sql — additional databases on the shared Postgres instance.
--
-- The docker-entrypoint creates POSTGRES_DB (gdetl, pipeline state) only.
-- Airflow metadata needs its own database. CREATE DATABASE cannot run inside
-- a transaction block — psql -f runs these statements in autocommit, so this
-- is safe here.
CREATE DATABASE airflow;
