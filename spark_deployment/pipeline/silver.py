"""Silver table writer (task 2.3): Bronze zip -> event_date-partitioned
Parquet in MinIO, manifest pre-filter idempotency.

Flow per batch: fget the verified Bronze zip, extract, silverize (parse +
cast + lineage columns via pipeline.silverize), stage locally as hive-
partitioned Parquet under work_dir/silver_stage/, upload to
`silver/events/event_date=X/…`, then transition the manifest row
downloaded -> silverized. Status is committed only after the objects exist
(same ordering rule as the download worker).

Idempotency: `run_silver` selects only manifest rows with status
'downloaded' (pre-filter), so a rerun writes nothing — no re-parse, no
re-upload, no object duplication. The analytical fingerprint over the
staged tree stays identical (task 2.3 DoD).

Read path: duckdb `read_parquet(glob, hive_partitioning=true)`.
"""
import logging
import tempfile
import zipfile
from datetime import UTC, datetime
from pathlib import Path

from minio import Minio

from pipeline.manifest import canonical_row, transition_status
from pipeline.silverize import ParseResult, quarantine_unknown, silverize_batch

logger = logging.getLogger(__name__)

SILVER_PREFIX = "silver/events"
STAGE_DIR_NAME = "silver_stage"

# Outcome strings returned by silver_batch / counted by run_silver.
OUTCOME_SILVERIZED = "silverized"
OUTCOME_FAILED = "failed"
OUTCOME_SKIPPED = "skipped"


def select_silverable_batches(
    conn, since: datetime | None = None, until: datetime | None = None
) -> list[dict]:
    """Manifest pre-filter: canonical rows with status 'downloaded'.

    DISTINCT ON + revision DESC keeps only the latest revision per batch_ts;
    a batch whose canonical row already moved past 'downloaded' is excluded.
    Optional since/until window (same shape as select_due_batches).
    """
    clauses = ["status = 'downloaded'"]
    params: list = []
    if since is not None:
        clauses.append("batch_ts >= %s")
        params.append(since)
    if until is not None:
        clauses.append("batch_ts <= %s")
        params.append(until)
    with conn.cursor() as cur:
        cur.execute(
            "SELECT DISTINCT ON (batch_ts) batch_ts, source_md5 "
            "FROM bronze_manifest "
            f"WHERE {' AND '.join(clauses)} "
            "ORDER BY batch_ts, revision DESC",
            params,
        )
        rows = cur.fetchall()
    return [{"batch_ts": r[0], "source_md5": r[1]} for r in rows]


def silver_batch(
    conn, client: Minio, bucket: str, batch_ts: datetime, source_md5: str, work_dir
) -> str:
    """Silverize one Bronze batch. Returns an outcome string."""
    row = canonical_row(conn, batch_ts)
    if row is None:
        raise ValueError(f"no manifest row for batch {batch_ts}")
    if row["status"] == OUTCOME_SILVERIZED:
        return OUTCOME_SKIPPED  # pre-filter is the gate; this guards direct calls
    if row["status"] != "downloaded":
        raise ValueError(f"batch {batch_ts} not silverable: status={row['status']}")

    with tempfile.TemporaryDirectory(dir=work_dir, prefix="silver-tmp-") as tmp:
        tsv_path = _fetch_and_extract(client, bucket, batch_ts, source_md5, tmp)
        result = silverize_batch(tsv_path, batch_ts)
        if result.status != "ok":
            from pipeline.drift import record_schema_drift

            quarantine_unknown(conn, batch_ts, tsv_path, result.column_count)
            record_schema_drift(conn, batch_ts, result.column_count)
            transition_status(conn, batch_ts, source_md5, OUTCOME_FAILED)
            return OUTCOME_FAILED
        stage_subdir = _stage_path(work_dir, batch_ts, source_md5)
        _write_staged_parquet(result, stage_subdir)
        _upload_staged(client, bucket, batch_ts, source_md5, stage_subdir)
        _record_dq(conn, batch_ts, source_md5, result)
    # object(s) verified present before the status moves (spec rule 4 shape)
    transition_status(conn, batch_ts, source_md5, OUTCOME_SILVERIZED)
    return OUTCOME_SILVERIZED


def _record_dq(conn, batch_ts, source_md5, result) -> None:
    """Run DQ checks and persist the report to manifest.dq_status (3.2)."""
    from pipeline.dq import record_dq_status, run_dq_checks

    dq = run_dq_checks(result.df, result.column_count, result.schema_version)
    record_dq_status(conn, batch_ts, source_md5, dq)


def _stage_path(work_dir, batch_ts: datetime, source_md5: str) -> Path:
    """Persistent per-batch staging dir — survives so the fingerprint can
    be re-read after run_silver (duckdb read path)."""
    return (
        Path(work_dir)
        / STAGE_DIR_NAME
        / f"{batch_ts:%Y%m%d%H%M%S}-{source_md5[:8]}"
    )


def _fetch_and_extract(
    client, bucket, batch_ts, source_md5, tmp: str
) -> Path:
    """Download the verified Bronze zip, extract, return the TSV path."""
    from pipeline.downloader import bronze_key

    zip_path = Path(tmp) / f"{batch_ts:%Y%m%d%H%M%S}.zip"
    client.fget_object(bucket, bronze_key(batch_ts, source_md5), str(zip_path))
    with zipfile.ZipFile(zip_path) as zf:
        zf.extractall(tmp)
        # Bronze zips contain exactly one TSV.
        tsv_path = Path(tmp) / zf.namelist()[0]
    if not tsv_path.is_file():
        raise ValueError(f"bronze zip for {batch_ts} contained no data file")
    return tsv_path


def _write_staged_parquet(result: ParseResult, stage_subdir: Path) -> None:
    """Hive-partitioned Parquet under the persistent stage dir."""
    stage_subdir.mkdir(parents=True, exist_ok=True)
    result.df.write_parquet(stage_subdir, partition_by=["event_date"])


def _upload_staged(client, bucket, batch_ts, source_md5, stage_subdir: Path) -> None:
    """Upload staged partition files to unique Silver keys.

    The filename embeds batch_ts + md5 prefix, so two batches landing in the
    same event_date partition never overwrite each other.
    """
    fname = f"{batch_ts:%Y%m%d%H%M%S}-{source_md5[:8]}.parquet"
    for staged in sorted(stage_subdir.rglob("*.parquet")):
        rel_dir = staged.parent.relative_to(stage_subdir)  # event_date=YYYY-MM-DD
        key = f"{SILVER_PREFIX}/{rel_dir}/{fname}"
        client.fput_object(bucket, key, str(staged))


def run_silver(
    conn,
    client: Minio,
    bucket: str,
    work_dir,
    since: datetime | None = None,
    until: datetime | None = None,
) -> dict[str, int]:
    """Silverize every pre-filter-selected batch; counts outcomes."""
    counts: dict[str, int] = {OUTCOME_SILVERIZED: 0, OUTCOME_FAILED: 0}
    for batch in select_silverable_batches(conn, since=since, until=until):
        outcome = silver_batch(
            conn, client, bucket, batch["batch_ts"], batch["source_md5"], work_dir
        )
        counts[outcome] = counts.get(outcome, 0) + 1
    return counts


def _naive_utc(dt):
    """Normalize a datetime to naive UTC (duckdb returns local-tz values)."""
    if dt is None:
        return None
    if dt.tzinfo is not None:
        dt = dt.astimezone(UTC).replace(tzinfo=None)
    return dt


def fingerprint_parquet(work_dir) -> dict:
    """Analytical fingerprint over staged Silver parquet (DuckDB read path).

    Returns {row_count, distinct_global_event_ids, sum_num_mentions,
    max_batch_ts}; timestamps normalized to naive UTC.
    """
    import duckdb

    glob = str(Path(work_dir) / STAGE_DIR_NAME / "**" / "*.parquet")
    row = duckdb.sql(
        """
        SELECT count(*) AS row_count,
               count(DISTINCT "GlobalEventID") AS distinct_global_event_ids,
               sum("NumMentions")::BIGINT AS sum_num_mentions,
               max("batch_ts") AS max_batch_ts
        FROM read_parquet(?, hive_partitioning = true, union_by_name = true)
        """,
        params=[glob],
    ).fetchone()
    return {
        "row_count": int(row[0]),
        "distinct_global_event_ids": int(row[1]),
        "sum_num_mentions": int(row[2]),
        "max_batch_ts": _naive_utc(row[3]),
    }
