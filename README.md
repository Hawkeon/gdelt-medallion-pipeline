# GDELT Data Engineering Pipeline

End-to-end ETL pipeline processing the [GDELT Global Knowledge Graph](https://www.gdeltproject.org/) — 300M+ geopolitical events updated every 15 minutes.

## What is GDELT?

GDELT monitors broadcast, print, and web news worldwide in 100+ languages and identifies people, locations, organizations, themes, events — updated in real-time. This pipeline extracts, cleans, and models that data into an analytics-ready star schema.

## Architecture

```mermaid
flow TB
    GDELT["GDELT masterfilelist.txt<br/>15-min updates"]

    subgraph Bronze["Bronze Layer"]
        FETCH["fetch_master_file_list"]
        DOWNLOAD["download_batch<br/>Parallel Threads"]
        MANIFEST["ManifestStore<br/>Delta Table"]
        RAW["Raw CSV<br/>data/bronze/"]
    end

    subgraph Silver["Silver Layer"]
        READ["Read CSV as Text"]
        SPLIT["Split by Tab<br/>Count Columns"]
        QUAR["QuarantineManager<br/>Bad Records"]
        SCHEMA["Apply Schema<br/>Type Casting"]
        MERGE["Delta Merge<br/>Upsert"]
        SIL["Silver Delta<br/>data/silver/"]
    end

    subgraph Gold["Gold Layer"]
        STAR["build_star_schema"]
        FACT["fact_events<br/>Measures"]
        DIM_A["dim_actor<br/>Actor Dimensions"]
        DIM_G["dim_geography<br/>Geo Dimensions"]
    end

    subgraph Orchestration["Airflow"]
        DAG["gdelt_incremental_pipeline<br/>TaskGroups"]
    end

    GDELT --> FETCH
    FETCH --> MANIFEST
    MANIFEST --> DOWNLOAD
    DOWNLOAD --> RAW
    RAW --> READ
    READ --> SPLIT
    SPLIT --> QUAR
    SPLIT --> SCHEMA
    SCHEMA --> MERGE
    MERGE --> SIL
    SIL --> STAR
    STAR --> FACT
    STAR --> DIM_A
    STAR --> DIM_G
    DAG --> Bronze
    DAG --> Silver
    DAG --> Gold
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
