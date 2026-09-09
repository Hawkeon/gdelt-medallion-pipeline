"""Maintenance jobs (task 2.5): rewrite_data_files (hourly compaction),
masterfilelist snapshot expiration, delete_orphan_files. Replaces the old
gdelt_vacuum DAG.

Compaction: per partition directory, all parquet files are merged into a
single `compacted-{content_md5[:8]}.parquet` and the originals removed.
Partitioned prefixes (silver/events, gold/fact_events) keep the
event_date=X hive layout — the merged file is written with
PARTITION_BY (event_date) so the partition column stays out of the file
content, exactly like batch files. Flat prefixes (dim dirs) get one plain
file. Window-scoped: a directory is only touched when every batch-ident
file inside falls within [since, until], so backfills outside the window
are left alone.

Orphan cleanup: an object is an orphan when its batch ident (batch_ts +
md5, or batch_ts + md5[:8] for parquet) matches no manifest row of ANY
revision. Killed writes leave exactly such objects: a silver/gold upload
whose manifest transition never committed, or bronze objects superseded
by a replacement. `compacted-*` files carry no single batch ident — they
are skipped (compaction owns their lifecycle). `_pending/` is not scanned
(MinIO lifecycle owns it, task 1.6).

Snapshot expiration: deletes masterfilelist_snapshots rows older than
`retention_days` (default 30).
"""
import hashlib
import logging
import tempfile
from datetime import UTC, datetime
from pathlib import Path

from minio import Minio

from pipeline.gold import GOLD_PREFIX
from pipeline.silver import SILVER_PREFIX

logger = logging.getLogger(__name__)

COMPACTED_PREFIX = "compacted-"
BRONZE_PREFIX = "batch_ts="
PARTITIONED_PREFIXES = (SILVER_PREFIX, f"{GOLD_PREFIX}/fact_events")
FLAT_PREFIXES = (f"{GOLD_PREFIX}/dim_actor", f"{GOLD_PREFIX}/dim_geography")


def rewrite_data_files(
    client: Minio,
    bucket: str,
    work_dir,
    since: datetime | None = None,
    until: datetime | None = None,
) -> dict[str, int]:
    """Compact every eligible partition dir into a single parquet file."""
    compacted = 0
    for prefix in PARTITIONED_PREFIXES:
        for dir_key in _partition_dirs(client, bucket, prefix):
            if _compact_dir(
                client, bucket, work_dir, dir_key, hive=True, since=since, until=until
            ):
                compacted += 1
    for prefix in FLAT_PREFIXES:
        if _compact_dir(client, bucket, work_dir, prefix, hive=False, since=since, until=until):
            compacted += 1
    return {"partitions_compacted": compacted}


def _partition_dirs(client, bucket, prefix: str) -> list[str]:
    """Distinct parent dirs of *.parquet under prefix (recursive)."""
    dirs = set()
    for o in client.list_objects(bucket, prefix=f"{prefix}/", recursive=True):
        if o.object_name.endswith(".parquet"):
            dirs.add(o.object_name.rsplit("/", 1)[0])
    return sorted(dirs)


def _compact_dir(
    client,
    bucket,
    work_dir,
    dir_key: str,
    hive: bool,
    since: datetime | None,
    until: datetime | None,
) -> bool:
    """Merge all files in one partition dir into one compacted file.

    Returns True when the dir was compacted. Skips (returns False) when the
    dir holds fewer than two files, holds an unknown filename layout, or any
    batch-ident file falls outside the window.
    """
    files = [
        o.object_name
        for o in client.list_objects(bucket, prefix=f"{dir_key}/", recursive=False)
    ]
    batch: list[tuple[str, datetime]] = []
    others: list[str] = []
    for key in files:
        fname = key.rsplit("/", 1)[-1]
        if fname.startswith(COMPACTED_PREFIX):
            others.append(key)
            continue
        ident = _parse_batch_ident(fname)
        if ident is None:
            return False  # unknown layout — never touch
        ts, _ = ident
        if since is not None and ts < since:
            return False
        if until is not None and ts > until:
            return False
        batch.append((key, ts))
    if not batch or len(batch) + len(others) < 2:
        return False

    import duckdb

    with tempfile.TemporaryDirectory(dir=work_dir, prefix="maint-compact-") as tmp:
        base = Path(tmp)
        for key in files:
            fname = key.rsplit("/", 1)[-1]
            # hive dirs keep the event_date=X segment so duckdb can recover
            # the partition column from the path.
            dest = (
                base / dir_key.rsplit("/", 1)[-1] / fname if hive else base / fname
            )
            dest.parent.mkdir(parents=True, exist_ok=True)
            client.fget_object(bucket, key, str(dest))
        glob = str(base / "**" / "*.parquet") if hive else str(base / "*.parquet")
        con = duckdb.connect()
        try:
            # Two steps: duckdb mis-binds parameters when read_parquet(?) is
            # nested directly inside a partitioned COPY TO ?.
            con.execute(
                "CREATE TABLE merged AS SELECT * FROM "
                "read_parquet(?, hive_partitioning=?, union_by_name=?)",
                [glob, hive, True],  # union: mixed Parquet schemas (58/61-col
                # legacy + per-batch type inference) merge instead of casting
            )
            if hive:
                con.execute(
                    "COPY (SELECT * FROM merged) TO ? "
                    "(FORMAT PARQUET, PARTITION_BY (event_date), COMPRESSION ZSTD)",
                    [str(base / "out")],
                )
                out_files = sorted((base / "out").rglob("*.parquet"))
            else:
                con.execute(
                    "COPY (SELECT * FROM merged) TO ? (FORMAT PARQUET, COMPRESSION ZSTD)",
                    [str(base / "out.parquet")],
                )
                out_files = [base / "out.parquet"]
        finally:
            con.close()
        # Content-hash name: same partition content -> same key (idempotent).
        digest = hashlib.md5(out_files[0].read_bytes()).hexdigest()
        new_key = f"{dir_key}/{COMPACTED_PREFIX}{digest[:8]}.parquet"
        client.fput_object(bucket, new_key, str(out_files[0]))
    # Originals removed only after the merged file exists.
    for key in files:
        client.remove_object(bucket, key)
    return True


def _parse_batch_ident(fname: str) -> tuple[datetime, str] | None:
    """Parse {YYYYMMDDHHMMSS}-{md5[:8]}.parquet into (ts, md5_prefix)."""
    if not fname.endswith(".parquet"):
        return None
    stem = fname[: -len(".parquet")]
    ts_part, sep, md5_part = stem.partition("-")
    if not sep or len(ts_part) != 14 or not ts_part.isdigit():
        return None
    try:
        ts = datetime.strptime(ts_part, "%Y%m%d%H%M%S")
    except ValueError:
        return None
    if len(md5_part) != 8:
        return None
    return ts.replace(tzinfo=UTC), md5_part


def expire_snapshots(conn, retention_days: int = 30) -> int:
    """Delete masterfilelist_snapshots rows older than retention_days."""
    with conn.cursor() as cur:
        cur.execute(
            "DELETE FROM masterfilelist_snapshots "
            "WHERE snapshot_ts < now() - %s * interval '1 day'",
            (retention_days,),
        )
        return cur.rowcount


def delete_orphan_files(
    conn,
    client: Minio,
    bucket: str,
    since: datetime | None = None,
    until: datetime | None = None,
) -> dict[str, int]:
    """Remove objects no manifest row (any revision) references.

    Scans bronze batch_ts=…, silver/ and gold/ prefixes; parses each key's
    batch ident and deletes it when the (batch_ts, md5) pair is unknown.
    Objects outside [since, until] and compacted files are skipped.
    """
    refs, refs8 = _manifest_refs(conn, since, until)
    deleted = 0
    for o in client.list_objects(bucket, prefix=BRONZE_PREFIX, recursive=True):
        if _bronze_is_orphan(o.object_name, refs, since, until):
            client.remove_object(bucket, o.object_name)
            deleted += 1
    for prefix in (
        SILVER_PREFIX,
        f"{GOLD_PREFIX}/dim_actor",
        f"{GOLD_PREFIX}/dim_geography",
        f"{GOLD_PREFIX}/fact_events",
    ):
        for o in client.list_objects(bucket, prefix=f"{prefix}/", recursive=True):
            if _parquet_is_orphan(o.object_name, refs8, since, until):
                client.remove_object(bucket, o.object_name)
                deleted += 1
    return {"deleted": deleted}


def _manifest_refs(conn, since, until) -> tuple[set, set]:
    """(batch_ts_str, md5) pairs from ALL manifest revisions in window."""
    clauses: list[str] = []
    params: list = []
    if since is not None:
        clauses.append("batch_ts >= %s")
        params.append(since)
    if until is not None:
        clauses.append("batch_ts <= %s")
        params.append(until)
    with conn.cursor() as cur:
        cur.execute(
            "SELECT batch_ts, source_md5 FROM bronze_manifest"
            + (f" WHERE {' AND '.join(clauses)}" if clauses else ""),
            params,
        )
        rows = cur.fetchall()
    refs = {(ts.strftime("%Y%m%d%H%M%S"), md5) for ts, md5 in rows}
    refs8 = {(ts.strftime("%Y%m%d%H%M%S"), md5[:8]) for ts, md5 in rows}
    return refs, refs8


def _in_window(ts: datetime, since, until) -> bool:
    if since is not None and ts < since:
        return False
    if until is not None and ts > until:
        return False
    return True


def _bronze_is_orphan(key: str, refs: set, since, until) -> bool:
    """batch_ts={ts}/{md5}/{fname} — orphan when (ts, md5) not in manifest."""
    seg0, _, rest = key.partition("/")
    if not seg0.startswith(BRONZE_PREFIX):
        return False
    ts_str = seg0[len(BRONZE_PREFIX):]
    md5_part = rest.partition("/")[0]
    try:
        ts = datetime.strptime(ts_str, "%Y%m%d%H%M%S").replace(tzinfo=UTC)
    except ValueError:
        return False
    if len(md5_part) != 32:
        return False
    if not _in_window(ts, since, until):
        return False
    return (ts_str, md5_part) not in refs


def _parquet_is_orphan(key: str, refs8: set, since, until) -> bool:
    ident = _parse_batch_ident(key.rsplit("/", 1)[-1])
    if ident is None:
        return False  # compacted-* / unknown — never delete
    ts, md5_prefix = ident
    if not _in_window(ts, since, until):
        return False
    return (ts.strftime("%Y%m%d%H%M%S"), md5_prefix) not in refs8
