-- Everything below belongs to this project, not Airflow — switch into the
-- dedicated database created by 00_create_database.sql.
\c stockmonitor

-- ============================================================================
-- tracked_symbols
--
-- Single source of truth for which symbols the producer subscribes to on
-- Finnhub's WebSocket. Add, remove, or toggle is_active with a normal
-- INSERT/UPDATE/DELETE — the producer re-reads this table every ~60s and
-- adjusts its subscriptions live, no restart needed.
--
-- Finnhub's free tier caps one connection at 50 simultaneous subscriptions;
-- producer/finnhub_producer.py enforces that limit defensively (MAX_SYMBOLS).
-- ============================================================================

CREATE TABLE IF NOT EXISTS tracked_symbols (
    symbol      TEXT PRIMARY KEY,
    is_active   BOOLEAN NOT NULL DEFAULT TRUE,
    added_date  DATE NOT NULL DEFAULT CURRENT_DATE
);

COPY tracked_symbols (symbol)
FROM '/docker-entrypoint-initdb.d/tracked_symbols_seed.csv'
WITH (FORMAT csv, HEADER true);


-- ============================================================================
-- watchlist
--
-- Regulatory reference data, joined against each night's trades by
-- spark_batch/audit_job.py. Distinct from tracked_symbols above: a symbol can
-- be streamed without ever appearing here — that just means it currently has
-- no compliance restriction (the audit job's LEFT JOIN treats "no row" as
-- "nothing to flag").
--
-- position_limit is left NULL until real accumulated volume tells us what a
-- meaningful limit actually is — a guessed number isn't used here.
-- ============================================================================

CREATE TABLE IF NOT EXISTS watchlist (
    symbol           TEXT PRIMARY KEY,
    restriction_type TEXT,     -- 'RESTRICTED', 'WATCH', or NULL (no restriction)
    position_limit   NUMERIC,  -- max daily traded volume before it's a violation; NULL = no limit yet
    reason           TEXT,
    added_date       DATE NOT NULL DEFAULT CURRENT_DATE
);

COPY watchlist (symbol, restriction_type, position_limit, reason)
FROM '/docker-entrypoint-initdb.d/watchlist_seed.csv'
WITH (FORMAT csv, HEADER true);


-- ============================================================================
-- audit_runs
--
-- One row per nightly audit_job.py run. The Airflow DAG reads violation_count
-- from here to decide whether to alert, without needing to read Parquet.
-- ============================================================================

CREATE TABLE IF NOT EXISTS audit_runs (
    id               SERIAL PRIMARY KEY,
    trade_date       DATE NOT NULL,
    total_trades     BIGINT NOT NULL,
    total_volume     NUMERIC NOT NULL,
    violation_count  INT NOT NULL,
    run_timestamp    TIMESTAMP NOT NULL
);