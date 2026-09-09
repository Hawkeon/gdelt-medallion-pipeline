# Setup

GDELT v2 pipeline: pure-Python stages (Polars / DuckDB / psycopg) against
Postgres (manifest state) + MinIO (Parquet trees), with Airflow running the
scheduled v2 DAGs. No Spark.

## Prereqs

- Podman (rootless) with podman-compose, or Docker + Docker Compose v2
- 4 GB RAM available to the containers
- 20 GB free disk (Bronze grows ~2 GB/month)

## Install

```bash
cd GDETL/spark_deployment
cp .env.example .env
docker compose up -d --build
```

Wait for `airflow-init` to finish (one-time DB migration). Check:

```bash
docker compose ps
docker compose logs airflow-init | tail -20
```

Services: `gdetl-postgres` (state DB), `airflow-init/webserver/scheduler`,
`gdetl-minio` (Bronze S3 + Parquet target, console :9001) + `minio-init`
(bucket, versioning, `_pending/` lifecycle).

## Run

### Scheduled (Airflow DAGs)

| DAG | Schedule | What |
|-----|----------|------|
| `gdelt_snapshot_dag` | every 15 min | masterfilelist snapshot → `masterfilelist_snapshots` |
| `gdelt_download_dag` | every 15 min | slot scan + chunked download → Bronze zips in MinIO |

Airflow UI: http://localhost:8080 (admin/admin).

### Manual stage runs (silverize / gold / maintenance)

Stages run as pipeline modules — one batch (or a window) per call, against
the compose Postgres + MinIO. Pre-filters make reruns no-ops.

```bash
cd spark_deployment
python - <<'PY'
import asyncio, logging
from datetime import UTC, datetime, timedelta
import psycopg, aiohttp
from minio import Minio
from pipeline.manifest import select_due_batches
from pipeline.downloader import DownloadConfig, run_worker

conn = psycopg.connect("postgresql://gdetl:gdetl@127.0.0.1:5432/gdetl")
client = Minio("127.0.0.1:9000", access_key="gdetl", secret_key="gdetlsecret", secure=False)
# download due batches
batches = select_due_batches(conn)
print(asyncio.run(run_worker(conn, client, DownloadConfig(), batches)))
conn.commit()  # stage functions never open their own transaction
PY
```

Silver / gold / metrics / audit run the same way with the stage functions:
`run_silver`, `run_gold`, `record_metrics`, `audit_cross_batch_duplicates`
(module docstrings carry the exact call shape). Batch windows pass
`since`/`until` kwargs to keep reruns scoped. Alerting is one stage call
too — `run_health_check(conn, AlertConfig.from_env())` evaluates freshness
+ drop rate and fires webhooks on breach (see Maintenance table below).

## Access

| Service | URL | Creds |
|---------|-----|-------|
| Airflow | http://localhost:8080 | admin / admin |
| MinIO console | http://localhost:9001 | gdetl / gdetlsecret (from `.env`) |
| Postgres | 127.0.0.1:5432 (localhost-only) | gdetl / gdetl |

Query the pipeline state DB:

```bash
psql postgresql://gdetl:gdetl@127.0.0.1:5432/gdetl -c \
  "SELECT batch_ts, status FROM bronze_manifest ORDER BY batch_ts DESC LIMIT 5"
```

### Read path (v2 pipeline)

The v2 pipeline (spark_deployment/pipeline/) writes Parquet trees to MinIO:
Silver under `silver/events/event_date=X/`, Gold under `gold/` (dims at the
fixed current-state keys `gold/dim_actor/current.parquet` +
`gold/dim_geography/current.parquet`, facts under
`gold/fact_events/event_date=X/{batch}-{md5[:8]}.parquet`). The Parquet
files carry no partition column — the `event_date=X` path segment is the
partition, so reads must use `hive_partitioning=true`.

Sample queries over a mirrored tree (see `pipeline/query.py`):

```bash
mc alias set local http://127.0.0.1:9000 gdetl gdetlsecret
mc mirror --overwrite local/bronze/silver/events ./silver
mc mirror --overwrite local/bronze/gold ./gold

python -c "
import duckdb
# rows ingested per event_date (silver)
duckdb.sql(\"SELECT CAST(event_date AS VARCHAR) day, count(*) n \
FROM read_parquet('silver/**/*.parquet', hive_partitioning=true) \
GROUP BY CAST(event_date AS VARCHAR) ORDER BY day\").show()
# most-reported actors by event count (gold star)
duckdb.sql(\"SELECT da.actor_name, count(*) events \
FROM read_parquet('gold/fact_events/**/*.parquet', hive_partitioning=true) f \
JOIN read_parquet('gold/dim_actor/*.parquet') da ON da.actor_key = f.actor1_key \
WHERE da.actor_name != '' GROUP BY da.actor_name ORDER BY events DESC LIMIT 5\").show()
# NumMentions summed per action country (gold star)
duckdb.sql(\"SELECT coalesce(sum(f.num_mentions), 0) \
FROM read_parquet('gold/fact_events/**/*.parquet', hive_partitioning=true) f \
JOIN read_parquet('gold/dim_geography/*.parquet') dg ON dg.geo_key = f.action_geo_key \
WHERE dg.geo_country_code = 'US'\").fetchone()
"
```

Analysts mirror the whole prefix (never single objects) — dims are global
current-state tables; reading a subset of dim objects would under-count.

## Config

`.env` keys (see `.env.example`):

| Var | Default | Purpose |
|-----|---------|---------|
| `GDETL_PG_USER/PASSWORD/DB` | gdetl / gdetl / gdetl | pipeline state DB |
| `GDETL_PG_PORT` | 5432 | host port (localhost-only bind) |
| `GDETL_MINIO_ACCESS_KEY/SECRET_KEY` | gdetl / gdetlsecret | MinIO creds |
| `GDETL_MINIO_ENDPOINT` | minio:9000 | in-network endpoint for DAGs |
| `AIRFLOW_SQL_ALCHEMY_CONN` | postgres://gdetl:gdetl@…/airflow | Airflow metastore |
| `AIRFLOW_CONN_GDETL_PG` | postgres://…/gdetl | pipeline DB conn for DAGs |
| `AIRFLOW_ADMIN_USER/PASSWORD` | admin / admin | webserver login |
| `AIRFLOW_FERNET_KEY` / `AIRFLOW_WEBSERVER_SECRET_KEY` | (set in prod) | Airflow secrets |
| `GDETL_ALERT_WEBHOOK_URL` | (unset) | webhook target; unset = log-only fires |
| `GDETL_ALERT_FRESHNESS_MAX_SECONDS` | 1800 | freshness SLI (spec rule 14) |
| `GDETL_ALERT_DROP_RECENT_MIN` / `GDETL_ALERT_DROP_BASELINE_H` | 120 / 24 | drop-rate spike windows |
| `GDETL_ALERT_DROP_SPIKE_DELTA` | 0.05 | recent rate must exceed baseline + delta |
| `GDETL_ALERT_MIN_INTERVAL_SECONDS` | 1800 | dedup between same-kind fires |

MinIO + Postgres bind `127.0.0.1` only — never expose publicly.

## Maintenance

| Task | Cadence | How |
|------|---------|-----|
| `_pending/` lifecycle purge | automatic | minio-init ILM rule (24h) |
| Raw-zip expiry (90-day Bronze audit window) | automatic | minio-init ILM rule: `batch_ts=` prefix, expire 90 days (spec rule 15) |
| masterfilelist snapshot retention | automatic | `expire_snapshots` (task 2.5, 30 days) |
| Alerting health check | every 15 min (cron or scheduler) | `run_health_check` — freshness > 30 min / drop-rate spike → webhook (task 5.1); deduped per kind, see `GDETL_ALERT_*` config |
| Backfill / bulk operations | on demand | windowed stage reruns — see [OPERATIONS.md](OPERATIONS.md) (task 5.2 runbook) |
| DR verify + restore drill | quarterly (or after infra change) | versioning check + version restore drill — see [OPERATIONS.md](OPERATIONS.md) (task 5.3) |
| Pipeline metrics review | ad hoc | `pipeline_metrics` table (task 3.4) |
| Cross-batch dup audit | ad hoc | `audit_cross_batch_duplicates` (task 3.3) |
| GDELT schema change | automatic | drift event + quarantine (task 3.5) |
| Airflow image rebuild | on dep change | `make rebuild` |

## Troubleshooting

| Symptom | Fix |
|---------|-----|
| `airflow-init` hangs | `docker compose logs airflow-init`; check `AIRFLOW_FERNET_KEY` set |
| Bronze download slow | raise `DownloadConfig.concurrency`; check egress bandwidth |
| Batch stuck `new` | slot not published yet — grace window (4 h) then `permanently_missing` |
| `failed` batches | manifest status; rerun stage (pre-filter re-selects `failed`) |
| Schema drift quarantine | expected on GDELT release — see [SCHEMA_EVOLUTION.md](SCHEMA_EVOLUTION.md) |
| DAG not appearing | `docker compose restart airflow-scheduler`; check `dags/` mount |

## Layout

```
spark_deployment/
├── pipeline/           # v2 stages + read path (manifest, fetcher, downloader,
│                       #   silverize, gold, dq, audit, metrics, drift, query…)
├── dags/               # gdelt_snapshot_dag.py, gdelt_download_dag.py
├── migrations/         # 000_databases.sql … 003_alert_events.sql
├── docker-compose.yml  # airflow + postgres + minio
├── Dockerfile.airflow
├── Makefile            # compose ops
└── .env.example
```
