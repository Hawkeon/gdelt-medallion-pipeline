"""Cross-batch duplicate audit (task 3.3): post-silverize, threshold-based.

Reads the staged Silver tree (all batches) with DuckDB and counts
GlobalEventIDs appearing in more than one batch_ts. A GlobalEventID
spanning batches is a cross-batch duplicate — a repeat of the same event
in two ingest files.

Threshold pinned from live-bronze measurement, 2026-08-31 (same sample as
task 3.2): 40 batches / 42,213 rows contained ZERO duplicate
GlobalEventIDs, so the allowed rate is 0.0 — any cross-batch repeat flags
the audit. The audit records, it does not block; consumers are the
metrics/alerts path (3.4, 5.1).
"""
import logging
from pathlib import Path

logger = logging.getLogger(__name__)

ALLOWED_CROSS_BATCH_DUPLICATE_RATE = 0.0

STAGE_DIR_NAME = "silver_stage"


def audit_cross_batch_duplicates(work_dir) -> dict:
    """Audit the staged Silver tree for GlobalEventIDs spanning >1 batch.

    Returns {passed, total_rows, distinct_geids, duplicate_geids,
    duplicate_rate, allowed_rate}. Empty tree passes with zeros.
    """
    import duckdb

    glob = str(Path(work_dir) / STAGE_DIR_NAME / "**" / "*.parquet")
    if not any(Path(work_dir).joinpath(STAGE_DIR_NAME).rglob("*.parquet")):
        return {
            "passed": True,
            "total_rows": 0,
            "distinct_geids": 0,
            "duplicate_geids": 0,
            "duplicate_rate": 0.0,
            "allowed_rate": ALLOWED_CROSS_BATCH_DUPLICATE_RATE,
        }
    # Stats from the group table (one row per GlobalEventID); the total row
    # count comes from a scalar subquery so no JOIN multiplies the counts.
    total_rows, distinct_geids, duplicate_geids = duckdb.sql(
        """
        WITH geid_batches AS (
            SELECT "GlobalEventID", count(DISTINCT batch_ts) AS n_batches
            FROM read_parquet(?, hive_partitioning = true, union_by_name = true)
            GROUP BY "GlobalEventID"
        )
        SELECT (SELECT count(*)
                FROM read_parquet(?, hive_partitioning = true, union_by_name = true))
                   AS total_rows,
               count(*) AS distinct_geids,
               coalesce(sum(CASE WHEN n_batches > 1 THEN 1 ELSE 0 END), 0)
                   AS duplicate_geids
        FROM geid_batches
        """,
        params=[glob, glob],
    ).fetchone()
    rate = duplicate_geids / total_rows if total_rows else 0.0
    return {
        "passed": rate <= ALLOWED_CROSS_BATCH_DUPLICATE_RATE,
        "total_rows": int(total_rows),
        "distinct_geids": int(distinct_geids),
        "duplicate_geids": int(duplicate_geids),
        "duplicate_rate": rate,
        "allowed_rate": ALLOWED_CROSS_BATCH_DUPLICATE_RATE,
    }
