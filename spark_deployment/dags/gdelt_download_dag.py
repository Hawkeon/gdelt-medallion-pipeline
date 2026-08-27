"""GDELT batch download DAG (task 1.5, ADR-005: one parameterized DAG).

Two modes via dag_run.conf / params:
- incremental (default): resume from the manifest checkpoint, scheduled
  every 15 min. Manifest sync (task 1.3) runs first, then the download
  worker picks up due batches.
- backfill: {"mode": "backfill", "start": ..., "end": ...} — bounded,
  manually triggered. Manifest sync window grows to cover the range.

Parallelism model (spec rule 6): 1 mapped task = 1 chunk of N slots;
total HTTP parallelism = mapped_tasks × aiohttp concurrency. Chunk size
grows to respect Airflow's max_map_length guard (2880-slot backfill
completes chunked).

Paused on creation until task 1.6 adds the MinIO service to compose.
"""
import asyncio
import os
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

from airflow.decorators import dag, task

# Make the v2 core package importable from the DAG context.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pipeline.chunks import MAX_MAP_LENGTH, normalize_batches, plan_chunks  # noqa: E402
from pipeline.downloader import DownloadConfig, run_worker  # noqa: E402
from pipeline.fetcher import collect_masterfilelist  # noqa: E402
from pipeline.manifest import select_due_batches  # noqa: E402
from pipeline.snapshot import fetch_lines  # noqa: E402

MASTERFILELIST_URL = "http://data.gdeltproject.org/gdeltv2/masterfilelist.txt"
SNAPSHOT_WINDOW_DAYS = 14
FETCH_TIMEOUT_S = 300
CHUNK_SLOTS_DEFAULT = 96
CONCURRENCY_DEFAULT = 8
BACKFILL_MAX_DAYS = 90  # sanity guard; Bronze retention window (rule 15)


def _backfill_dates(params: dict) -> tuple[datetime, datetime]:
    """Parse + validate backfill range from dag_run params."""
    try:
        start = datetime.fromisoformat(params["start"])
        end = datetime.fromisoformat(params["end"])
    except KeyError as exc:
        raise ValueError("backfill mode requires 'start' and 'end' params") from exc
    if start > end:
        raise ValueError(f"backfill start {start} after end {end}")
    if (end - start).days > BACKFILL_MAX_DAYS:
        raise ValueError(
            f"backfill range too wide: {(end - start).days} days > {BACKFILL_MAX_DAYS}"
        )
    return start, end


@task
def sync_manifest(**context) -> dict:
    """Fetch masterfilelist, archive snapshot, upsert manifest (1.3)."""
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    params = context["params"]
    mode = params.get("mode", "incremental")
    hook = PostgresHook(postgres_conn_id="gdetl_pg")
    conn = hook.get_conn()
    snapshot_ts = datetime.now(UTC)
    if mode == "backfill":
        start, _ = _backfill_dates(params)
        window_days = max(SNAPSHOT_WINDOW_DAYS, (snapshot_ts - start).days + 1)
    else:
        window_days = SNAPSHOT_WINDOW_DAYS
    try:
        lines = fetch_lines(MASTERFILELIST_URL, timeout=FETCH_TIMEOUT_S)
        stats = collect_masterfilelist(conn, lines, snapshot_ts, window_days)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
    return stats


@task
def select_chunks(**context) -> list:
    """Due batches (mode-aware) split into chunk-sized mapped-task inputs."""
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    params = context["params"]
    mode = params.get("mode", "incremental")
    chunk_slots = int(params.get("chunk_slots", CHUNK_SLOTS_DEFAULT))
    hook = PostgresHook(postgres_conn_id="gdetl_pg")
    conn = hook.get_conn()
    try:
        if mode == "backfill":
            start, end = _backfill_dates(params)
            batches = select_due_batches(conn, since=start, until=end)
        else:
            batches = select_due_batches(conn)
        plan = plan_chunks(len(batches), chunk_slots, MAX_MAP_LENGTH)
    finally:
        conn.close()
    return [[batches[i] for i in chunk] for chunk in plan]


@task
def download_chunk(chunk: list, **context) -> dict:
    """One chunk of batches: bounded aiohttp concurrency inside the task."""
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    from minio import Minio

    params = context["params"]
    batches = normalize_batches(chunk)
    config = DownloadConfig(
        bucket=os.environ.get("GDETL_MINIO_BUCKET", "bronze"),
        concurrency=int(params.get("concurrency", CONCURRENCY_DEFAULT)),
    )
    client = Minio(
        os.environ.get("GDETL_MINIO_ENDPOINT", "minio:9000"),
        access_key=os.environ.get("GDETL_MINIO_ACCESS_KEY", "gdetl"),
        secret_key=os.environ.get("GDETL_MINIO_SECRET_KEY", "gdetlsecret"),
        secure=False,
    )
    hook = PostgresHook(postgres_conn_id="gdetl_pg")
    conn = hook.get_conn()
    try:
        counts = asyncio.run(run_worker(conn, client, config, batches))
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
    return counts


@dag(
    dag_id="gdelt_download",
    description="Chunked parallel GDELT batch download (task 1.5)",
    schedule="*/15 * * * *",
    start_date=datetime(2026, 8, 27, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,  # unpause after 1.6 (MinIO service in compose)
    params={
        "mode": "incremental",
        "chunk_slots": CHUNK_SLOTS_DEFAULT,
        "concurrency": CONCURRENCY_DEFAULT,
    },
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
    tags=["gdelt", "phase1"],
)
def gdelt_download():
    sync_manifest() >> download_chunk.expand(chunk=select_chunks())


gdelt_download()
