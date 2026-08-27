# GDELT Pipeline — Deployment

## Stack

- Apache Spark 3.5 (PySpark)
- Apache Airflow 2.8
- Delta Lake 3.2
- Python 3.11
- Docker Compose

Two services: `spark`, `airflow`. That's it.

## Run

```bash
cp .env.example .env
docker compose up -d --build
```

Airflow UI: http://localhost:8080 (admin/admin)

## DAGs

Single DAG: `gdelt_pipeline`.

| Param | Default | Purpose |
|-------|---------|---------|
| `mode` | `incremental` | `incremental` or `backfill` |
| `start_date` | — | YYYYMMDD (backfill) |
| `end_date` | — | YYYYMMDD (backfill) |
| `parallelism` | 4 | Spark partition count |

Incremental auto-runs every 15 min. Backfill:

```bash
airflow dags trigger gdelt_pipeline \
  --conf '{"mode":"backfill","start_date":"20260101","end_date":"20260131","parallelism":8}'
```

Or:

```bash
make backfill START=2026-01-01 END=2026-01-31
```

## Manual stage run

```bash
# Bronze
docker exec gdetl-spark-master spark-submit /opt/spark/apps/bronze/ingest_bronze.py --start-date 20260101

# Silver
docker exec gdetl-spark-master spark-submit /opt/spark/apps/silver/ingest_silver.py

# Gold
docker exec gdetl-spark-master spark-submit /opt/spark/apps/build_gold_star.py
```

## Query data

```bash
# Spark
docker exec -it gdetl-spark-master pyspark
>>> spark.read.format("delta").load("/data/silver/events").show()

# DuckDB (no Spark)
docker run --rm -v $(pwd)/data:/data python:3.11-slim \
  bash -c "pip install -q duckdb deltalake && python -c \"
import duckdb
duckdb.query(\\\"SELECT COUNT(*) FROM delta_scan('/data/gold/fact_events') as t\\\").show()
\""
```

## Storage layout

```
data/
├── bronze/         # raw CSVs, manifest Delta
├── silver/         # typed Delta events
├── gold/           # fact_events, dim_*, manifest
└── checkpoints/    # resume state
```

Override root: `GDELT_DATA_BASE_PATH=s3a://bucket/` in `.env`.

## Maintenance

```bash
make vacuum       # Delta VACUUM on all tables
make clean        # stop + remove containers (data preserved)
make rebuild      # rebuild images + restart
make logs         # tail all logs
```

## Production switch

`.env`:

```bash
AIRFLOW_DB=postgres
POSTGRES_PASSWORD=<strong>
AIRFLOW_FERNET_KEY=<generated: python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())">
AIRFLOW__WEBSERVER__SECRET_KEY=<strong>
SPARK_MASTER_URL=spark://your-master:7077
GDELT_DATA_BASE_PATH=s3a://your-bucket/
```

`docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d` (prod override file).

## What's gone from v1

- Trino, Superset
- Spark history server
- Separate Spark worker (now local mode)
- Airflow Postgres for dev (SQLite default)
- Dual DAGs (now one parameterized)
- Quarantine table (drops + logs)
- Per-thread Spark sessions (one session, Spark partitions)
