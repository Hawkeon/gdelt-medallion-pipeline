# Setup

## Prereqs

- Docker + Docker Compose v2
- 4 GB RAM available to Docker
- 20 GB free disk (Bronze layer grows ~2 GB/month)

## Install

```bash
git clone <repo>
cd GDETL/spark_deployment
cp .env.example .env
docker compose up -d --build
```

Wait for `airflow-init` to finish (one-time DB migration). Check:

```bash
docker compose ps
docker compose logs airflow-init | tail -20
```

## Run

### Incremental (auto, 15-min)

Airflow DAG `gdelt_pipeline` runs `mode=incremental` on `*/15 * * * *`. Nothing to do.

### Backfill (one-off)

```bash
make backfill START=2026-01-01 END=2026-01-31
```

Or via Airflow UI → DAGs → `gdelt_pipeline` → Trigger → conf:

```json
{"mode": "backfill", "start_date": "20260101", "end_date": "20260131", "parallelism": 8}
```

### Manual stage run

```bash
# Bronze only
docker exec gdetl-spark-master spark-submit /opt/spark/apps/bronze/ingest_bronze.py --start-date 20260101

# Silver only
docker exec gdetl-spark-master spark-submit /opt/spark/apps/silver/ingest_silver.py

# Gold only
docker exec gdetl-spark-master spark-submit /opt/spark/apps/build_gold_star.py
```

## Access

| Service | URL | Creds |
|---------|-----|-------|
| Airflow | http://localhost:8080 | admin / admin |

Query Delta tables:

```bash
docker exec -it gdetl-spark-master pyspark
>>> spark.read.format("delta").load("/data/silver/events").show(5)
>>> spark.read.format("delta").load("/data/gold/fact_events").count()
```

Or with DuckDB (no Spark):

```bash
docker run --rm -v $(pwd)/data:/data python:3.11-slim \
  pip install -q duckdb deltalake && python -c "
import duckdb
duckdb.query(\"SELECT * FROM delta_scan('/data/gold/fact_events') LIMIT 5\").show()
"
```

## Config

`.env` keys:

| Var | Default | Purpose |
|-----|---------|---------|
| `AIRFLOW_DB` | `sqlite` | `sqlite` or `postgres` |
| `POSTGRES_PASSWORD` | `airflow` | Postgres password (prod) |
| `AIRFLOW_FERNET_KEY` | (dev) | Airflow secret encryption |
| `SPARK_MASTER_URL` | `local[*]` | `local[*]`, `spark://host:7077` for cluster |
| `GDELT_DATA_BASE_PATH` | `/data` | Local lake root; swap to `s3a://...` for S3 |

## Production

1. Set `AIRFLOW_DB=postgres`.
2. Set strong `POSTGRES_PASSWORD`, `AIRFLOW_FERNET_KEY`, `AIRFLOW__WEBSERVER__SECRET_KEY`.
3. Set `GDELT_DATA_BASE_PATH=s3a://your-bucket/`.
4. Set `SPARK_MASTER_URL=spark://your-spark-master:7077`.
5. Run behind reverse proxy with TLS.
6. Mount Airflow logs to persistent volume or ship to S3/CloudWatch.

## Maintenance

| Task | Cadence | How |
|------|---------|-----|
| Delta VACUUM | weekly | `make vacuum` or scheduled task |
| Airflow DB cleanup | monthly | `airflow db clean` |
| Update GDELT schema | on drop-rate spike | see [SCHEMA_EVOLUTION.md](SCHEMA_EVOLUTION.md) |
| Docker image rebuild | on dep change | `make rebuild` |

## Troubleshooting

| Symptom | Fix |
|---------|-----|
| `airflow-init` hangs | `docker compose logs airflow-init`; check `AIRFLOW_FERNET_KEY` set |
| Bronze download slow | raise `--parallelism`; check egress bandwidth |
| Silver OOM | drop `spark.executor.memory` from `8g` to `4g` in `conf/spark-defaults.conf` |
| Schema mismatch warnings | normal for new GDELT release; see [SCHEMA_EVOLUTION.md](SCHEMA_EVOLUTION.md) |
| DAG not appearing | `docker compose restart airflow-scheduler`; check `dags/` mount |

## Layout

```
spark_deployment/
├── apps/              # PySpark entrypoints
│   ├── bronze/ingest_bronze.py
│   ├── silver/ingest_silver.py
│   └── build_gold_star.py
├── build/             # Core libs
│   ├── assets/        # bronze_assets, silver_assets, gold_assets
│   ├── io/            # delta_io, manifest, checkpoint
│   ├── schemas/       # gdelt_events, schema_versions, schema_detector
│   └── utils/         # spark_session, config
├── dags/gdelt_pipeline.py   # single DAG
├── data/              # bronze/, silver/, gold/
├── conf/              # spark defaults
├── docker-compose.yml
├── Dockerfile.spark
├── Dockerfile.airflow
└── Makefile
```
