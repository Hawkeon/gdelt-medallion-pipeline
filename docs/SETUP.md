# GDELT Pipeline — Contributor Setup Guide

## Quick Start

```bash
# 1. Clone the repo
git clone https://github.com/<your-username>/GDETL.git
cd GDETL

# 2. Start the stack
cd spark_deployment
cp .env.example .env    # Already has dev credentials — just for local testing
docker compose up -d

# 3. Initialize (optional)
ruflo init --start-all

# 4. Trigger a backfill
docker compose run --rm airflow-scheduler \
  airflow dags trigger gdelt_backfill_pipeline \
  --conf '{"year": 2026, "parallelism": 4}'

# 5. Watch progress
docker compose logs -f spark-master
```

## Accessing Services

| Service | URL | Credentials |
|---------|-----|-------------|
| Apache Airflow | http://localhost:8080 | admin / admin |
| Apache Superset | http://localhost:8088 | admin / admin |
| Spark Master | http://localhost:9090 | — |

## Project Structure

```
spark_deployment/
├── apps/              # PySpark job entrypoints (bronze/silver/gold)
├── build/             # Core business logic (assets, io, schemas, utils)
├── dags/              # Airflow pipeline DAGs
├── conf/              # Trino & Superset configs
├── data/              # Local data lake (Bronze → Silver → Gold)
│   ├── GDETL/         # Raw GDELT source files
│   ├── bronze/        # Ingested raw CSVs (Delta manifest)
│   ├── silver/        # Cleaned, typed Delta tables
│   └── gold/          # Star schema (fact_events, dim_actor, dim_geography)
├── docker-compose.yml # Full stack (Spark, Airflow, Trino, Superset)
└── Makefile           # Shortcut commands
```

## Environment Variables

The `.env.example` file in `spark_deployment/` contains all required environment variables with default dev credentials for local testing:

- `POSTGRES_PASSWORD` — Airflow PostgreSQL backend
- `AIRFLOW__WEBSERVER__SECRET_KEY` — Airflow session secret
- `SUPERSET_SECRET_KEY` — Superset secret key

> **Security note:** These are default dev/test credentials only. For production, generate new strong values and never commit real secrets to version control. Use a secret manager (AWS Secrets Manager, HashiCorp Vault, etc.) for production deployments.

## Running Pipeline Stages Manually

```bash
# Ingest Bronze (download GDELT data)
docker exec -it gdetl-spark-master spark-submit \
  /opt/spark/apps/bronze/ingest_bronze.py --start-year 2026

# Clean to Silver
docker exec -it gdetl-spark-master spark-submit \
  /opt/spark/apps/silver/ingest_silver.py

# Transform to Gold (star schema)
make gold
```

## Key Architecture Decisions

See [ARCHITECTURE.md](./ARCHITECTURE.md) and [SCHEMA_EVOLUTION.md](./SCHEMA_EVOLUTION.md) for deep-dives on:
- ADR-001: Medallion architecture (Bronze/Silver/Gold)
- ADR-002: Delta Lake for all tables
- ADR-003: Thread-based parallelism in Spark apps
- ADR-004: Schema evolution via column-count detection
