"""Manifest state machine + Postgres checkpoint operations (task 1.1).

Spec rule 2: same `batch_ts` + different `source_md5` = replacement event.
All revisions kept — unique key is `(batch_ts, source_md5)`, md5 is never
UPDATE-ed in place. Latest revision per batch_ts is canonical.

Spec rule 3: the manifest is the single checkpoint surface. Every status
change goes through `transition_status`, which enforces the matrix below.
"""
from datetime import datetime
from typing import Any

# Status transition matrix (spec rule 2). An edge exists iff it appears here.
TRANSITIONS: dict[str, set[str]] = {
    "new": {"downloaded", "failed", "permanently_missing"},
    "downloaded": {"silverized", "failed"},
    "silverized": {"gold_built", "failed"},
    "gold_built": {"replacement_detected"},
    "replacement_detected": {"reprocess_required"},
    "reprocess_required": {"downloaded", "failed"},
    "failed": {"new"},
    "permanently_missing": set(),  # terminal: grace window exhausted (spec rule 12)
}


def is_valid_transition(from_status: str, to_status: str) -> bool:
    """True if the matrix allows from_status -> to_status."""
    return to_status in TRANSITIONS.get(from_status, set())


def register_batch(
    conn, batch_ts: datetime, source_url: str, source_md5: str
) -> dict[str, Any]:
    """Insert a fresh manifest row (revision 1, status 'new').

    Idempotent: on (batch_ts, source_md5) conflict, returns the existing row.
    """
    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO bronze_manifest (batch_ts, source_url, source_md5) "
            "VALUES (%s, %s, %s) "
            "ON CONFLICT (batch_ts, source_md5) DO NOTHING",
            (batch_ts, source_url, source_md5),
        )
        cur.execute(
            "SELECT revision, status, source_md5 FROM bronze_manifest "
            "WHERE batch_ts = %s AND source_md5 = %s",
            (batch_ts, source_md5),
        )
        revision, status, md5 = cur.fetchone()
    return {"revision": revision, "status": status, "source_md5": md5}


def canonical_row(conn, batch_ts: datetime) -> dict[str, Any] | None:
    """Latest revision for batch_ts — the row that drives the pipeline."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT source_url, source_md5, revision, status, dq_status, created_ts "
            "FROM bronze_manifest "
            "WHERE batch_ts = %s ORDER BY revision DESC LIMIT 1",
            (batch_ts,),
        )
        row = cur.fetchone()
    if row is None:
        return None
    source_url, source_md5, revision, status, dq_status, created_ts = row
    return {
        "batch_ts": batch_ts,
        "source_url": source_url,
        "source_md5": source_md5,
        "revision": revision,
        "status": status,
        "dq_status": dq_status,
        "created_ts": created_ts,
    }


def detect_replacement(conn, batch_ts: datetime, source_md5: str) -> bool:
    """True if the canonical row for batch_ts has a different md5 (spec rule 2)."""
    row = canonical_row(conn, batch_ts)
    return row is not None and row["source_md5"] != source_md5


def select_due_batches(
    conn, since: datetime | None = None, until: datetime | None = None
) -> list[dict[str, Any]]:
    """Canonical rows needing download work (task 1.5 selection).

    Actionable statuses: new, reprocess_required, failed. Downloaded and
    permanently_missing rows are excluded; for multi-revision batches only
    the latest revision is returned (DISTINCT ON + revision DESC).
    """
    clauses = ["status IN ('new', 'reprocess_required', 'failed')"]
    params: list[Any] = []
    if since is not None:
        clauses.append("batch_ts >= %s")
        params.append(since)
    if until is not None:
        clauses.append("batch_ts <= %s")
        params.append(until)
    with conn.cursor() as cur:
        cur.execute(
            "SELECT DISTINCT ON (batch_ts) "
            "batch_ts, source_url, source_md5, revision, status, created_ts "
            "FROM bronze_manifest "
            f"WHERE {' AND '.join(clauses)} "
            "ORDER BY batch_ts, revision DESC",
            params,
        )
        rows = cur.fetchall()
    return [
        {
            "batch_ts": batch_ts,
            "source_url": source_url,
            "source_md5": source_md5,
            "revision": revision,
            "status": status,
            "created_ts": created_ts,
        }
        for batch_ts, source_url, source_md5, revision, status, created_ts in rows
    ]


def transition_status(
    conn, batch_ts: datetime, source_md5: str, to_status: str
) -> None:
    """Advance one row's status through the matrix.

    Raises ValueError on illegal transitions — fail fast, no silent state
    skips (spec rule 4: status is committed only via validated transitions).
    """
    with conn.cursor() as cur:
        cur.execute(
            "SELECT status FROM bronze_manifest "
            "WHERE batch_ts = %s AND source_md5 = %s",
            (batch_ts, source_md5),
        )
        row = cur.fetchone()
    if row is None:
        raise ValueError(
            f"no manifest row for batch {batch_ts} md5 {source_md5[:8]}…"
        )
    from_status = row[0]
    if not is_valid_transition(from_status, to_status):
        raise ValueError(f"illegal status transition: {from_status} -> {to_status}")
    with conn.cursor() as cur:
        cur.execute(
            "UPDATE bronze_manifest SET status = %s, last_attempt_ts = now() "
            "WHERE batch_ts = %s AND source_md5 = %s",
            (to_status, batch_ts, source_md5),
        )


def record_replacement(conn, batch_ts: datetime, new_md5: str) -> dict[str, Any]:
    """Spec rule 2 replacement event: same batch_ts, new md5.

    A fully-built batch is marked superseded: gold_built ->
    replacement_detected (md5 untouched, history kept). Rows in earlier
    states stay as-is — nothing was built from them yet.
    In both cases a new row is inserted: revision = old + 1, status =
    reprocess_required. Returns the new canonical row.
    """
    old = canonical_row(conn, batch_ts)
    if old is None:
        raise ValueError(f"cannot record replacement: no manifest row for {batch_ts}")
    if old["source_md5"] == new_md5:
        raise ValueError("cannot record replacement: md5 unchanged")
    with conn.cursor() as cur:
        if old["status"] == "gold_built":
            cur.execute(
                "UPDATE bronze_manifest SET status = 'replacement_detected' "
                "WHERE batch_ts = %s AND source_md5 = %s",
                (batch_ts, old["source_md5"]),
            )
        cur.execute(
            "INSERT INTO bronze_manifest "
            "(batch_ts, source_url, source_md5, revision, status) "
            "VALUES (%s, %s, %s, %s, 'reprocess_required')",
            (batch_ts, old["source_url"], new_md5, old["revision"] + 1),
        )
    return canonical_row(conn, batch_ts)
