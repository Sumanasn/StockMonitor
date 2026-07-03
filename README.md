# StockMonitor

A real-time market data pipeline and nightly compliance audit system, built on
Kafka, Spark Structured Streaming, Airflow, MinIO, and Postgres.

It streams live trades from Finnhub, computes rolling per-symbol volatility
metrics in real time, flags statistically unusual trading activity against
each symbol's own historical baseline, archives everything to a data lake,
and runs a nightly Spark batch job that audits the day's trades against a
regulatory watchlist.

## Architecture

```
Finnhub WebSocket
      │
      ▼
  producer/finnhub_producer.py ──────► Kafka (market-ticks)
      ▲                                      │
      │ subscribes to symbols from           ▼
      │ tracked_symbols (Postgres),   spark_streaming/volatility_job.py
      │ reconciled every ~60s               │        │
      │                                     │        ▼
      │                          MinIO (trade-ledger,      Kafka (vwap-metrics)
      │                           raw_ticks/, partitioned          │
      │                           by trade_date/symbol)            ▼
      │                                              spark_streaming/anomaly_detector.py
      │                                                  (per-symbol Welford z-score
      │                                                   baseline, no fixed thresholds)
      │                                                             │
      └─────────────────────────── auto-flags anomalies ───────────┘
                                    into watchlist (WATCH) in Postgres

Nightly, Airflow's nightly_audit_dag:

  data_quality/run_checks.py  ──►  spark_batch/audit_job.py  ──►  decide_alert
  (sanity-checks the day's         (joins the day's ticks           │
   raw ticks in MinIO)              against watchlist, writes       ├─► raise_alert (violations found)
                                     to MinIO compliance/ and        └─► no_violations_found
                                     Postgres audit_runs)
```

## Why two Postgres databases

The same Postgres server hosts two separate databases: `airflow` (Airflow's
own internal metadata — DAG runs, task history) and `stockmonitor` (this
project's own tables: `tracked_symbols`, `watchlist`, `audit_runs`). They're
kept apart so upgrading/migrating Airflow's schema can never collide with
application tables, even though both happen to live on one server for this
project's scale.

## Services

| Service                      | Purpose                                              | Exposed port |
|-------------------------------|-------------------------------------------------------|--------------|
| `producer`                   | Finnhub WebSocket → Kafka bridge                     | —            |
| `kafka` / `zookeeper`         | Message bus                                          | 9092         |
| `spark-master` / `spark-worker` | Spark cluster                                     | 8080 (UI)    |
| `spark-streaming-volatility`  | Rolling VWAP/volume per symbol → MinIO + Kafka       | —            |
| `spark-streaming-anomaly`     | Per-symbol statistical anomaly detection             | —            |
| `minio`                       | S3-compatible data lake (`trade-ledger`, `compliance`)| 9001 (console)|
| `postgres`                    | `airflow` + `stockmonitor` databases                 | 5432         |
| `redis`                       | Airflow's Celery broker                              | 6379         |
| `airflow-webserver`           | Airflow UI                                           | 8081         |

## Getting started

1. Copy `.env.example` to `.env` and fill in real values — most importantly
   `FINNHUB_TOKEN` (free at [finnhub.io](https://finnhub.io)) and your own
   passwords for MinIO/Postgres/Redis.
2. Build and start everything:
   ```
   docker compose build
   docker compose up -d
   ```
3. Check it's actually flowing:
   - `docker compose logs -f producer` — should show ticks being sent to Kafka.
   - `docker compose logs -f spark-streaming-anomaly` — prints scored windows
     every 30s once a symbol has enough history.
   - MinIO console at `http://localhost:9001` — `trade-ledger/raw_ticks/` fills
     in as data arrives.
   - Airflow UI at `http://localhost:8081` (admin/admin) — `nightly_audit_dag`
     runs once per day automatically.

## Managing which symbols are tracked

`tracked_symbols` in the `stockmonitor` Postgres database is the single
source of truth for what the producer subscribes to on Finnhub (capped at 50 —
Finnhub's free-tier limit per connection). Add, remove, or deactivate a
symbol with a normal SQL statement; the producer picks up the change within
~60 seconds, no restart required:

```sql
INSERT INTO tracked_symbols (symbol) VALUES ('SPY');
UPDATE tracked_symbols SET is_active = false WHERE symbol = 'GE';
```

## Compliance watchlist

`watchlist` holds regulatory exceptions — most tracked symbols have no row
here at all, which correctly means "no restriction." A symbol gets a row when:
- A human adds one with `restriction_type = 'RESTRICTED'` (a real compliance
  decision — never done automatically by this codebase), or
- `anomaly_detector.py` auto-inserts one with `restriction_type = 'WATCH'`
  after detecting a statistically unusual window (z-score > 3 against that
  symbol's own history) — clearly labeled in the `reason` column as
  machine-generated, since it's a candidate for review, not a confirmed issue.

`position_limit` (max daily volume before a violation) is left `NULL` until
enough real trading data has accumulated to set a meaningful, data-driven
threshold instead of a guess.

## Backfilling test data

`spark_batch/seed_data.py` generates a synthetic day of realistic-looking
tick data (including a deliberate volume surge) so `audit_job.py` can be
exercised without waiting for real data to accumulate:

```
docker exec spark-master spark-submit \
  --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
  /opt/spark_jobs/batch/seed_data.py --date 2026-07-01
```

## Project structure

```
producer/            Finnhub → Kafka bridge (containerized, always-on)
spark_streaming/      volatility_job.py (VWAP/volume/swing → Kafka)
                       anomaly_detector.py (per-symbol z-score baseline)
spark_batch/           audit_job.py (nightly compliance join)
                       seed_data.py (synthetic backfill for testing)
data_quality/          run_checks.py (pre-audit sanity gate)
airflow/dags/          nightly_audit_dag.py
watchlist/             Postgres schema + seed CSVs
Dockerfile.spark       bitnami/spark + pandas/pyarrow/psycopg2
Dockerfile.airflow     apache/airflow + Java + pyspark (for SparkSubmitOperator)
```