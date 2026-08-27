"""Integration tests for the manifest replacement flow (task 1.1 DoD).

DoD: md5 change on a built batch creates a new revision + reprocess state,
history preserved. Runs against the testcontainers Postgres (migrations
applied) — the same schema the compose stack uses.
"""
from datetime import UTC, datetime

import psycopg
from pipeline.manifest import (
    canonical_row,
    detect_replacement,
    record_replacement,
    register_batch,
    transition_status,
)

URL = "http://data.gdeltproject.org/gdeltv2/20260827000000.export.CSV.zip"
MD5_A = "a" * 32
MD5_B = "b" * 32

# Distinct batch_ts per test: the session-scoped Postgres persists rows across
# tests, so sharing one batch_ts would leak state between them.
BATCH_R = datetime(2026, 8, 27, 0, 0, tzinfo=UTC)  # replacement flow
BATCH_N = datetime(2026, 8, 26, 0, 0, tzinfo=UTC)  # md5-unchanged / unknown
BATCH_G = datetime(2026, 8, 25, 0, 0, tzinfo=UTC)  # non-gold_built guard


def advance_to_gold(conn, batch_ts, md5):
    """Register a fresh batch and walk it through the happy path."""
    row = register_batch(conn, batch_ts, URL, md5)
    assert row["status"] == "new"
    for status in ("downloaded", "silverized", "gold_built"):
        transition_status(conn, batch_ts, md5, status)


def fetch_history(conn, batch_ts):
    with conn.cursor() as cur:
        cur.execute(
            "SELECT revision, status, source_md5 FROM bronze_manifest "
            "WHERE batch_ts = %s ORDER BY revision",
            (batch_ts,),
        )
        return cur.fetchall()


def test_replacement_creates_new_revision_and_preserves_history(postgres):
    with psycopg.connect(postgres) as conn:
        advance_to_gold(conn, BATCH_R, MD5_A)

        assert detect_replacement(conn, BATCH_R, MD5_B)
        record_replacement(conn, BATCH_R, MD5_B)

        # history preserved: old row kept with its original md5, never
        # UPDATE-ed in place (spec rule 2)
        history = fetch_history(conn, BATCH_R)
        assert history == [
            (1, "replacement_detected", MD5_A),
            (2, "reprocess_required", MD5_B),
        ]

        # latest revision is canonical
        canonical = canonical_row(conn, BATCH_R)
        assert canonical["revision"] == 2
        assert canonical["source_md5"] == MD5_B
        assert canonical["status"] == "reprocess_required"

        # the new revision continues the pipeline normally
        transition_status(conn, BATCH_R, MD5_B, "downloaded")


def test_no_replacement_when_md5_unchanged_or_batch_unknown(postgres):
    with psycopg.connect(postgres) as conn:
        register_batch(conn, BATCH_N, URL, MD5_A)
        assert not detect_replacement(conn, BATCH_N, MD5_A)
        assert not detect_replacement(
            conn, datetime(2026, 8, 24, 0, 0, tzinfo=UTC), MD5_A
        )


def test_replacement_on_fresh_batch_keeps_old_row_untouched(postgres):
    with psycopg.connect(postgres) as conn:
        register_batch(conn, BATCH_G, URL, MD5_A)
        # a fresh batch can be replaced too (GDELT re-publishes a slot before
        # we ever download it). Only a gold_built row gets marked
        # replacement_detected; a never-processed row just stays as-is.
        record_replacement(conn, BATCH_G, MD5_B)
        assert fetch_history(conn, BATCH_G) == [
            (1, "new", MD5_A),
            (2, "reprocess_required", MD5_B),
        ]
        assert canonical_row(conn, BATCH_G)["revision"] == 2
