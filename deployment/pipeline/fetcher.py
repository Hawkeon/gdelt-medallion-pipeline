"""masterfilelist fetcher: manifest sync (task 1.3).

Every 15 min the DAG fetches masterfilelist.txt. The events-export slice of
the rolling window is archived into `masterfilelist_snapshots` (task 0.2a,
pipeline.snapshot) AND synced into `bronze_manifest` (this module):

- new batch_ts        -> register (revision 1, status 'new')
- known batch, same md5 -> no-op
- known batch, new md5  -> replacement event (spec rule 2)
"""
from datetime import datetime
from typing import Any

from pipeline.manifest import canonical_row, record_replacement, register_batch
from pipeline.snapshot import (
    SnapshotRow,
    filter_window,
    insert_snapshot,
    parse_line,
)


def classify(canonical: dict[str, Any] | None, md5: str) -> str:
    """Decide what a masterfilelist row means for the manifest."""
    if canonical is None:
        return "register"
    if canonical["source_md5"] == md5:
        return "unchanged"
    return "replace"


def sync_manifest(conn, rows: list[SnapshotRow]) -> dict[str, int]:
    """Upsert windowed masterfilelist rows into bronze_manifest.

    Idempotent: re-syncing the same rows changes nothing. Returns action counts.
    """
    stats = {"registered": 0, "unchanged": 0, "replaced": 0}
    for row in rows:
        action = classify(canonical_row(conn, row.batch_ts), row.md5)
        if action == "register":
            register_batch(conn, row.batch_ts, row.url, row.md5)
            stats["registered"] += 1
        elif action == "replace":
            record_replacement(conn, row.batch_ts, row.md5)
            stats["replaced"] += 1
        else:
            stats["unchanged"] += 1
    return stats


def collect_masterfilelist(
    conn, lines, snapshot_ts: datetime, window_days: int
) -> dict[str, int]:
    """DAG entrypoint: parse + window + archive + manifest-sync one fetch.

    The snapshot archive (task 0.2a) and the manifest upsert (this task)
    run from the same fetch — one masterfilelist download feeds both.
    """
    rows = [r for r in (parse_line(line) for line in lines) if r is not None]
    kept = filter_window(rows, now=snapshot_ts, window_days=window_days)
    snapshot_inserted = insert_snapshot(conn, snapshot_ts, kept)
    return {
        "parsed_rows": len(rows),
        "windowed_rows": len(kept),
        "snapshot_inserted": snapshot_inserted,
        **sync_manifest(conn, kept),
    }
