-- Runs first (docker-entrypoint-initdb.d executes files in alphabetical
-- order, and "00_" sorts before "seed_watchlist.sql").
--
-- Creates a separate database for this project's own tables
-- (tracked_symbols, watchlist, audit_runs), kept apart from Airflow's own
-- metadata database (POSTGRES_DB=airflow) so the two schemas never collide
-- and can be backed up/migrated independently — even though both live on
-- this same Postgres server.
CREATE DATABASE stockmonitor;