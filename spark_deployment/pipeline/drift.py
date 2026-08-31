"""Schema-drift events (task 3.5): unknown column count → structured
`schema_drift` event + batch quarantine + pipeline continues (spec rule 7).

Automates the ADR-004 runbook: instead of guessing a schema for an
unknown column count, the batch is quarantined (pipeline.silverize.
quarantine_unknown) and one schema_drift_events row is recorded with the
detected count and the registry counts known at detection time. The
pipeline degrades, it never breaks — subsequent batches keep flowing.

Dedup on (batch_ts, column_count): reprocessing the same drift batch
never duplicates events (rerun-safe across sessions).
"""
import json
import logging
from datetime import datetime

from pipeline.registry import REGISTRY

logger = logging.getLogger(__name__)


def known_column_counts() -> list[int]:
    """Sorted registry column counts at detection time."""
    return sorted(REGISTRY)


def ensure_drift_table(conn) -> None:
    """CREATE TABLE IF NOT EXISTS — idempotent on fresh and existing DBs
    (matches migrations/002_schema_drift.sql)."""
    with conn.cursor() as cur:
        cur.execute(
            "CREATE TABLE IF NOT EXISTS schema_drift_events ("
            "    batch_ts      TIMESTAMPTZ NOT NULL,"
            "    column_count  INTEGER     NOT NULL,"
            "    known_counts  JSONB       NOT NULL,"
            "    reason        TEXT        NOT NULL,"
            "    detected_at   TIMESTAMPTZ NOT NULL DEFAULT now(),"
            "    PRIMARY KEY (batch_ts, column_count)"
            ")"
        )
    conn.commit()


def record_schema_drift(
    conn, batch_ts: datetime, column_count: int
) -> bool:
    """Record one schema_drift event. Returns True if inserted, False if a
    previous event for (batch_ts, column_count) already existed."""
    ensure_drift_table(conn)
    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO schema_drift_events "
            "(batch_ts, column_count, known_counts, reason) "
            "VALUES (%s, %s, %s::jsonb, %s) ON CONFLICT DO NOTHING",
            (
                batch_ts,
                column_count,
                json.dumps(known_column_counts()),
                f"unknown_schema_cols={column_count}",
            ),
        )
        inserted = cur.rowcount == 1
    conn.commit()
    return inserted
