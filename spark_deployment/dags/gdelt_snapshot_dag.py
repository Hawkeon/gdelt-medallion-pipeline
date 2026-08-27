"""GDELT masterfilelist fetcher (tasks 0.2a + 1.3).

Every 15 min, fetch masterfilelist.txt and:
- archive the events-export slice into `masterfilelist_snapshots` (0.2a:
  evidence base for spike 0.2b) — no historical archive existed before
- sync `bronze_manifest`: register new batches, detect md5 changes as
  replacement events (1.3, spec rule 2)

Postgres connection: Airflow connection id `gdetl_pg` (set via
AIRFLOW_CONN_GDETL_PG in docker-compose, pointing at the gdetl-postgres
service).
"""
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

# Make the v2 core package importable from the DAG context.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pipeline.fetcher import collect_masterfilelist  # noqa: E402
from pipeline.snapshot import fetch_lines  # noqa: E402

MASTERFILELIST_URL = "http://data.gdeltproject.org/gdeltv2/masterfilelist.txt"
SNAPSHOT_WINDOW_DAYS = 14
DOWNLOAD_TIMEOUT_SEC = 300


def snapshot_masterfilelist(**context) -> dict:
    """Fetch masterfilelist, archive snapshot, sync manifest. Returns stats."""
    hook = PostgresHook(postgres_conn_id="gdetl_pg")
    conn = hook.get_conn()
    snapshot_ts = datetime.now(UTC)
    try:
        lines = fetch_lines(MASTERFILELIST_URL, timeout=DOWNLOAD_TIMEOUT_SEC)
        stats = collect_masterfilelist(
            conn, lines, snapshot_ts, SNAPSHOT_WINDOW_DAYS
        )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
    return {"snapshot_ts": snapshot_ts.isoformat(), **stats}


with DAG(
    dag_id="gdelt_masterfilelist_snapshot",
    description="15-min masterfilelist.txt snapshot into Postgres (0.2a)",
    schedule="*/15 * * * *",
    start_date=datetime(2026, 8, 27, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["gdelt", "phase0"],
) as dag:
    PythonOperator(
        task_id="snapshot_masterfilelist",
        python_callable=snapshot_masterfilelist,
    )
