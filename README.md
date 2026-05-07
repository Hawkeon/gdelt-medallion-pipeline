# GDELT Data Engineering Pipeline

End-to-end ETL pipeline processing the [GDELT Global Knowledge Graph](https://www.gdeltproject.org/) — 300M+ geopolitical events updated every 15 minutes.

## What is GDELT?

GDELT monitors broadcast, print, and web news worldwide in 100+ languages and identifies people, locations, organizations, themes, events — updated in real-time. This pipeline extracts, cleans, and models that data into an analytics-ready star schema.

## Architecture

```
GDELT masterfilelist.txt (15-min updates)
          │
          ▼
┌─────────────────────────────────────────────┐
│              BRONZE LAYER                   │
│  fetch_master_file_list                     │
│       │                                     │
│  download_batch (Parallel Threads)          │
│       │                                     │
│  ManifestStore (Delta Table)                │
│       │                                     │
│  Raw CSV  ──►  data/bronze/                │
└─────────────────────────────────────────────┘
          │
          ▼
┌─────────────────────────────────────────────┐
│              SILVER LAYER                    │
│  Read CSV as Text                           │
│       │                                     │
│  Split by Tab / Count Columns               │
│       ├──► QuarantineManager (bad records)  │
│       └──► Apply Schema / Type Casting      │
│                    │                        │
│               Delta Merge (Upsert)           │
│                    │                        │
│  Silver Delta  ──►  data/silver/           │
└─────────────────────────────────────────────┘
          │
          ▼
┌─────────────────────────────────────────────┐
│               GOLD LAYER                     │
│         build_star_schema                    │
│    ┌──────────┼──────────┐                   │
│    ▼          ▼          ▼                   │
│ fact_events  dim_actor  dim_geography        │
│  (measures)  (actors)   (geo)               │
└─────────────────────────────────────────────┘

Airflow DAG orchestrates Bronze → Silver → Gold
```

## Tech Stack

| Layer | Technology |
|-------|------------|
| Compute | Apache Spark 3.5.8 (PySpark) |
| Storage | Delta Lake 3.2.0 |
| Orchestration | Apache Airflow 2.8 |
| Query | Trino |
| BI | Apache Superset |
| Container | Docker Compose |

## Quick Start

```bash
# 1. Start the stack
cd spark_deployment
docker compose up -d

# 2. Initialize memory & swarm (optional)
ruflo init --start-all

# 3. Trigger backfill for 2026
docker compose run --rm airflow-scheduler \
  airflow dags trigger gdelt_backfill_pipeline \
  --conf '{"year": 2026, "parallelism": 4}'

# 4. Watch progress
docker compose logs -f spark-master
```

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
