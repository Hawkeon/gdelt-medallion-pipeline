# GDELT Data Engineering Pipeline

End-to-end ETL for [GDELT Global Knowledge Graph](https://www.gdeltproject.org/) — 300M+ geopolitical events, updated every 15 min. Downloads raw feeds, cleans + types them, models into a star schema. Built on a pure-Python v2 pipeline (Polars / DuckDB / Postgres / MinIO); the former PySpark + Delta stack (v1) was removed 2026-09-07.

## Stack

| Layer | Tool | Why |
|-------|------|-----|
| Compute | Pure Python 3.12 (Polars, DuckDB, psycopg, aiohttp) | No cluster — single operator |
| Storage | MinIO (S3-compatible), Parquet | Content-addressed Bronze zips, hive-partitioned Parquet trees |
| Metadata | Postgres 16 | `bronze_manifest` state machine, snapshots, metrics, quarantine, alert dedup |
| Orchestration | Apache Airflow 2.8 | v2 DAGs (snapshot collector, chunked download) |
| Runtime | Docker Compose | One-command stack (airflow + postgres + minio) |

## Architecture

```
GDELT masterfilelist.txt (15-min slots)
          │
          ▼
┌──────────────────────────────┐
│  BRONZE  (MinIO, zips)       │
│  slot scan → download worker │
│  content-addressed keys      │
│  manifest: Postgres state    │
└──────────────────────────────┘
          │  Polars: parse + cast + row-hash
          ▼
┌──────────────────────────────┐
│  SILVER  (MinIO, Parquet)    │
│  schema registry 58/61 cols  │
│  DQ checks → quarantine      │
│  drift events on new schema  │
└──────────────────────────────┘
          │  DuckDB: star build
          ▼
┌──────────────────────────────┐
│  GOLD    (MinIO, Parquet)    │
│  fact_events (event_date=X/) │
│  dim_actor / dim_geography   │
└──────────────────────────────┘
          │  DuckDB read path
          ▼
       Analysts (mc mirror + duckdb SELECT — see docs/SETUP.md)
```

Key contracts (full spec: [spec.md](spec.md), task plan: [Plans.md](Plans.md)):

- One batch = one 15-min GDELT slot; manifest rows keyed `(batch_ts, source_md5)` with revision history — never mutate md5 in place.
- Status transitions (`new → downloaded → silverized → gold_built → …`) commit only after the artifact exists; stage runs pre-filter on status, so reruns are no-ops (idempotency).
- Unknown GDELT schema (column-count drift) → batch quarantined + `schema_drift_events` row + pipeline continues.
- Gold dims are current-state tables under fixed keys; facts accumulate one file per batch under `event_date=` partitions.

## Quick Start

```bash
cd spark_deployment
cp .env.example .env        # docker compose + DAG env
docker compose up -d --build

# Airflow UI:  http://localhost:8080 (admin/admin)
# MinIO console: http://localhost:9001 (gdetl/gdetlsecret)
```

Airflow runs the scheduled v2 DAGs (snapshot collector every 15 min, chunked download). Silverize / gold / maintenance stages run manually as pipeline modules — see [docs/SETUP.md](docs/SETUP.md).

## Test

```bash
python -m pytest            # 160+ tests, integration runs against testcontainers
python -m pytest --cov=spark_deployment   # ≥ 80% required (90%+)
```

## Docs

- [docs/SETUP.md](docs/SETUP.md) — install, run, read path
- [docs/OPERATIONS.md](docs/OPERATIONS.md) — backfill, bulk ops, DR drill
- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) — design decisions (ADRs)
- [docs/SCHEMA_EVOLUTION.md](docs/SCHEMA_EVOLUTION.md) — GDELT schema drift handling
- [docs/spikes/](docs/spikes/) — measurement reports behind the redesign
- [spec.md](spec.md) — v2 spec (rules, contracts)
- [Plans.md](Plans.md) — task plan with evidence

## Layout

```
spark_deployment/
├── pipeline/           # v2 pipeline modules (fetcher, downloader, silverize,
│                       #   gold, manifest, dq, audit, metrics, drift, alert,
│                       #   query…)
├── dags/               # Airflow DAGs (snapshot collector 0.2a, download 1.5)
├── migrations/         # Postgres schema (manifest, snapshots, quarantine, …)
├── docker-compose.yml  # airflow + postgres + minio
├── Dockerfile.airflow
└── Makefile            # compose ops
```

## Data Layers

| Layer | Description |
|-------|-------------|
| **Bronze** | Raw GDELT zips in MinIO, content-addressed, written once (versioned; ILM: `_pending/` 24 h, raw zips 90-day audit window) |
| **Silver** | Typed Parquet, partitioned `event_date=X`, DQ-checked, quarantine for bad/unknown-schema rows |
| **Gold** | Star schema — `fact_events`, `dim_actor`, `dim_geography` |
