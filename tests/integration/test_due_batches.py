"""Integration tests: select_due_batches (task 1.5 DAG selection).

Which manifest rows the download DAG picks up: new, reprocess_required,
failed — latest revision only, excluded terminal states.
"""
from datetime import UTC, datetime

import psycopg
from pipeline.manifest import (
    record_replacement,
    register_batch,
    select_due_batches,
    transition_status,
)

# Distinct batch_ts per test: session-scoped Postgres persists rows.
B_DUE = datetime(2026, 8, 17, 0, 0, tzinfo=UTC)
B_DONE = datetime(2026, 8, 17, 0, 15, tzinfo=UTC)
B_FAIL = datetime(2026, 8, 17, 0, 30, tzinfo=UTC)
B_MISS = datetime(2026, 8, 17, 0, 45, tzinfo=UTC)
B_REPL = datetime(2026, 8, 17, 1, 0, tzinfo=UTC)
B_IN = datetime(2026, 8, 16, 0, 0, tzinfo=UTC)
B_OUT = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
MD5_A = "a" * 32
MD5_B = "b" * 32


def url(ts):
    return f"http://gdelt/{ts:%Y%m%d%H%M%S}.export.CSV.zip"


def test_select_due_batches_only_returns_actionable_statuses(postgres):
    with psycopg.connect(postgres) as conn:
        register_batch(conn, B_DUE, url(B_DUE), MD5_A)
        register_batch(conn, B_DONE, url(B_DONE), MD5_A)
        register_batch(conn, B_FAIL, url(B_FAIL), MD5_A)
        register_batch(conn, B_MISS, url(B_MISS), MD5_A)
        transition_status(conn, B_DONE, MD5_A, "downloaded")
        transition_status(conn, B_FAIL, MD5_A, "failed")
        transition_status(conn, B_MISS, MD5_A, "permanently_missing")
        due = select_due_batches(conn)
        mine = {
            b["batch_ts"]
            for b in due
            if b["batch_ts"] in (B_DUE, B_DONE, B_FAIL, B_MISS)
        }
        assert mine == {B_DUE, B_FAIL}


def test_select_due_batches_returns_latest_revision_only(postgres):
    with psycopg.connect(postgres) as conn:
        register_batch(conn, B_REPL, url(B_REPL), MD5_A)
        record_replacement(conn, B_REPL, MD5_B)
        due = [b for b in select_due_batches(conn) if b["batch_ts"] == B_REPL]
        assert len(due) == 1  # non-canonical revision not selected twice
        assert due[0]["revision"] == 2
        assert due[0]["source_md5"] == MD5_B


def test_select_due_batches_range_filter(postgres):
    with psycopg.connect(postgres) as conn:
        register_batch(conn, B_IN, url(B_IN), MD5_A)
        register_batch(conn, B_OUT, url(B_OUT), MD5_A)
        due = select_due_batches(
            conn,
            since=datetime(2026, 8, 15, 0, 0, tzinfo=UTC),
            until=datetime(2026, 8, 16, 23, 59, tzinfo=UTC),
        )
        assert {b["batch_ts"] for b in due} == {B_IN}
