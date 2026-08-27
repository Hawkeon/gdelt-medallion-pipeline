# GDELT Data Engineering Pipeline

End-to-end ETL for [GDELT Global Knowledge Graph](https://www.gdeltproject.org/) — 300M+ geopolitical events, updated every 15 min. Downloads raw feeds, cleans + types them, models into star schema. Analytics-ready Delta tables.

## Stack

| Layer | Tool | Why |
|-------|------|-----|
| Compute | Apache Spark 3.5 (PySpark, local mode) | Single node, no cluster ops |
| Storage | Delta Lake 3.2 | ACID upserts, time-travel, schema enforce |
| Orchestration | Apache Airflow 2.8 | DAG scheduling + retries |
| Metadata | SQLite (dev) / Postgres (prod) | Airflow metastore |
| Runtime | Docker Compose | One-command stack |
| Lang | Python 3.11 | PySpark, Airflow operators |

**Cut from v1:** Trino, Superset, Spark history server, separate worker node, Airflow Postgres for dev, dual DAGs, quarantine layer, per-thread Spark sessions. Query Delta directly via Spark SQL or any Delta-compatible client (DuckDB, Athena).

## Architecture

```
GDELT masterfilelist.txt (15-min)
          │
          ▼
┌──────────────────────┐
│  BRONZE              │
│  fetch_master_list   │
│  download_batch      │
│  manifest (Delta)    │
│  data/bronze/        │
└──────────────────────┘
          │
          ▼
┌──────────────────────┐
│  SILVER              │
│  parse + cast        │
│  bad rows → drop     │
│  delta merge (upsert)│
│  data/silver/        │
└──────────────────────┘
          │
          ▼
┌──────────────────────┐
│  GOLD                │
│  build_star_schema   │
│  fact_events         │
│  dim_actor           │
│  dim_geography       │
└──────────────────────┘

Airflow DAG: bronze → silver → gold
One parameterized DAG covers incremental + backfill.
```

## Quick Start

```bash
# 1. Start stack
cd spark_deployment
cp .env.example .env
docker compose up -d --build

# 2. Trigger backfill
make backfill START=2026-01-01 END=2026-01-31

# 3. Watch
docker compose logs -f airflow-scheduler
```

Incremental runs every 15 min via Airflow schedule. No manual trigger needed.

## Access

| Service | URL | Creds |
|---------|-----|-------|
| Airflow | http://localhost:8080 | admin / admin |

Query data via Spark:

```bash
docker exec -it gdetl-spark-master pyspark
>>> spark.read.format("delta").load("/data/silver/events").show(5)
```

Or with DuckDB (no Spark needed) — see [spark_deployment/README.md](spark_deployment/README.md).

## Layout

```
spark_deployment/
├── apps/              # PySpark entrypoints
│   ├── bronze/        # ingest_bronze.py
│   ├── silver/        # ingest_silver.py
│   └── build_gold_star.py
├── build/             # Core libs
│   ├── assets/        # bronze/silver/gold transforms
│   ├── io/            # Delta, checkpoint, manifest
│   ├── schemas/       # GDELT StructTypes + detector
│   └── utils/         # spark_session, config
├── dags/              # single gdelt_pipeline.py
├── data/              # bronze/, silver/, gold/
├── docker-compose.yml # 2 services: spark, airflow
├── Dockerfile.spark
├── Dockerfile.airflow
└── Makefile
```

## Docs

- [docs/SETUP.md](docs/SETUP.md) — install + run
- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) — design decisions
- [docs/SCHEMA_EVOLUTION.md](docs/SCHEMA_EVOLUTION.md) — GDELT schema handling
- [spark_deployment/README.md](spark_deployment/README.md) — deployment details

## Why these cuts

- **No Trino** — Delta queryable via Spark SQL, DuckDB, Athena. Extra hop = extra ops for no gain.
- **No Superset** — query via Jupyter or DuckDB CLI. Add later if BI needed.
- **No separate worker** — local mode on one box. Scale up = swap to `spark://master:7077`, no code change.
- **No quarantine table** — bad rows dropped with reason logged. Full audit trail in manifest.
- **One DAG** — parameterized. No code duplication.
- **Single SparkSession per job** — threadpool removed. Parallelism = Spark partitions, not Python threads.

## Data Layers

| Layer | Description |
|-------|-------------|
| **Bronze** | Raw GDELT CSV files, exactly as downloaded, with manifest tracking |
| **Silver** | Schema-enforced, type-cast, deduplicated Delta tables with quarantine |
| **Gold** | Star schema — `fact_events`, `dim_actor`, `dim_geography` |

## Key Features

- **Parallel ingestion** — ThreadPoolExecutor for both Bronze (download) and Silver (processing)
- **Schema evolution** — Auto-detects column count from CSV header and falls back gracefully
- **Thread-safe checkpointing** — File locking prevents race conditions across workers
- **Idempotent quarantine** — Bad records deduplicated by content hash; re-runs stay clean
- **Time-travel ready** — Delta Lake retention enables point-in-time queries
- **Docker-native** — Full stack in `docker compose`, no local Spark install needed
