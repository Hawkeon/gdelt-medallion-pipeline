"""Pipeline metrics (task 3.4): per stage per run, persisted to
pipeline_metrics (migrations/001_initial.sql), fetchable for Airflow XCom
and alerting.

Table shape: one row per (run_ts, stage); freshness/lag/duration in
seconds, drop_rate a 0..1 fraction. record_metrics upserts only the
fields given (partial update on conflict), so each stage writes its own
columns without clobbering the rest. Unknown field names fail fast —
boundary validation against the schema contract.
"""
import json
import logging
from datetime import datetime
from typing import Any

logger = logging.getLogger(__name__)

# Column set of pipeline_metrics minus the key columns (run_ts, stage).
METRIC_FIELDS = frozenset(
    {
        "freshness",
        "drop_rate",
        "lag",
        "download_bytes",
        "download_duration",
        "silver_row_count",
        "gold_row_count",
        "quarantine_row_count",
        "schema_version",
        "batch_status_counts",
    }
)


def record_metrics(
    conn, run_ts: datetime, stage: str, metrics: dict[str, Any]
) -> None:
    """Upsert one stage's metrics for a run. Unknown fields raise ValueError."""
    unknown = set(metrics) - METRIC_FIELDS
    if unknown:
        raise ValueError(f"unknown metric field(s): {sorted(unknown)}")
    if not stage:
        raise ValueError("stage must be a non-empty string")
    columns = sorted(metrics)
    set_clause = ", ".join(f"{c} = EXCLUDED.{c}" for c in columns)
    # dicts (batch_status_counts) serialize to JSON for the JSONB column.
    params = [
        json.dumps(v) if isinstance(v, dict) else v for v in (metrics[c] for c in columns)
    ]
    with conn.cursor() as cur:
        cur.execute(
            f"INSERT INTO pipeline_metrics (run_ts, stage, {', '.join(columns)}) "
            f"VALUES (%s, %s, {', '.join('%s' for _ in columns)}) "
            f"ON CONFLICT (run_ts, stage) DO UPDATE SET {set_clause}",
            [run_ts, stage, *params],
        )
    conn.commit()


def fetch_metrics(conn, run_ts: datetime) -> list[dict[str, Any]]:
    """All stage rows for one run; columns with no recorded value are None."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT stage, freshness, drop_rate, lag, download_bytes, "
            "download_duration, silver_row_count, gold_row_count, "
            "quarantine_row_count, schema_version, batch_status_counts "
            "FROM pipeline_metrics WHERE run_ts = %s ORDER BY stage",
            (run_ts,),
        )
        cols = [d.name for d in cur.description]
        return [dict(zip(cols, row, strict=True)) for row in cur.fetchall()]


def collect_manifest_metrics(
    conn, since: datetime | None = None, until: datetime | None = None
) -> dict[str, Any]:
    """Manifest-derived metrics: freshness, lag, drop_rate,
    quarantine_row_count, batch_status_counts.

    All computed over canonical rows (latest revision per batch_ts) so
    replacement revisions don't double-count. Optional since/until window
    (inclusive on batch_ts) scopes both manifest and quarantine counts.
    """
    clauses = []
    params: list[Any] = []
    if since is not None:
        clauses.append("batch_ts >= %s")
        params.append(since)
    if until is not None:
        clauses.append("batch_ts <= %s")
        params.append(until)
    where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    with conn.cursor() as cur:
        cur.execute(
            "WITH canonical AS ("
            "  SELECT DISTINCT ON (batch_ts) batch_ts, status, created_ts, "
            "         last_attempt_ts "
            f"  FROM bronze_manifest {where} ORDER BY batch_ts, revision DESC"
            "), "
            "agg AS ("
            "  SELECT count(*) AS total, "
            "         count(*) FILTER (WHERE status = 'permanently_missing') "
            "             AS dropped, "
            "         extract(epoch FROM (now() - max(batch_ts))) AS lag_s, "
            "         extract(epoch FROM (now() - max("
            "             coalesce(last_attempt_ts, created_ts)))) AS freshness_s "
            "  FROM canonical"
            ") "
            "SELECT total, dropped, lag_s, freshness_s, "
            "       coalesce((SELECT jsonb_object_agg(status, n) FROM ("
            "           SELECT status, count(*) AS n FROM canonical "
            "           GROUP BY status) s), '{}'::jsonb) "
            "FROM agg",
            params,
        )
        total, dropped, lag_s, freshness_s, status_counts = cur.fetchone()
        cur.execute(f"SELECT count(*) FROM quarantine {where}", params)
        quarantine_rows = cur.fetchone()[0]
    return {
        "freshness": float(freshness_s) if freshness_s is not None else 0.0,
        "lag": float(lag_s) if lag_s is not None else 0.0,
        "drop_rate": float(dropped / total) if total else 0.0,
        "quarantine_row_count": int(quarantine_rows),
        "batch_status_counts": status_counts,
    }
