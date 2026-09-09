"""DQ checks (task 3.2): schema validation, row-count bounds, within-batch
duplicate detection + GlobalEventID duplicate-rate measurement.

Each check returns {passed, …detail}; `record_dq_status` persists the whole
report to manifest.dq_status (JSONB). Checks record, they do not block —
the batch still silverizes; alerts/metrics consume dq_status (3.4, 5.1).

Duplicate-rate threshold pinned from measurement, 2026-08-31: 40 live
Bronze batches sampled (42,213 rows) had ZERO duplicate GlobalEventIDs.
GDELT's GlobalEventID is designed unique, so the allowed rate is 0.0 —
any within-batch duplicate flags the check.
"""
import json
import logging

import polars as pl

logger = logging.getLogger(__name__)

MIN_ROWS_PER_BATCH = 1
MAX_ROWS_PER_BATCH = 500_000
ALLOWED_DUPLICATE_RATE = 0.0


def run_dq_checks(df, column_count: int | None, schema_version: str | None) -> dict:
    """Pure checks over a silverized batch. Returns the dq_status shape."""
    rows = df.height
    return {
        "schema": {
            "passed": schema_version is not None,
            "column_count": column_count,
            "schema_version": schema_version,
        },
        "row_count": {
            "passed": MIN_ROWS_PER_BATCH <= rows <= MAX_ROWS_PER_BATCH,
            "rows": rows,
            "bounds": [MIN_ROWS_PER_BATCH, MAX_ROWS_PER_BATCH],
        },
        "within_batch_duplicates": _duplicate_check(df),
    }


def _duplicate_check(df: pl.DataFrame) -> dict:
    """GlobalEventID duplicates within the batch: count + rate vs pinned rate."""
    rows = df.height
    duplicate_rows = 0
    if rows:
        counts = df.group_by("GlobalEventID").len()
        extra = counts.filter(pl.col("len") > 1).select((pl.col("len") - 1).sum())
        duplicate_rows = int(extra.item())
    rate = duplicate_rows / rows if rows else 0.0
    return {
        "passed": rate <= ALLOWED_DUPLICATE_RATE,
        "duplicate_rows": duplicate_rows,
        "duplicate_rate": rate,
        "allowed_rate": ALLOWED_DUPLICATE_RATE,
    }


def record_dq_status(conn, batch_ts, source_md5: str, dq: dict) -> None:
    """Persist the check report to manifest.dq_status (JSONB)."""
    with conn.cursor() as cur:
        cur.execute(
            "UPDATE bronze_manifest SET dq_status = %s::jsonb "
            "WHERE batch_ts = %s AND source_md5 = %s",
            (json.dumps(dq), batch_ts, source_md5),
        )
    conn.commit()
