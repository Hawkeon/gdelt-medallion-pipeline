"""Integration tests for pipeline.fetcher.sync_manifest (task 1.3 DoD).

DoD: detecting an md5 replacement of the same batch_ts passes. Runs against
the testcontainers Postgres — the same schema compose uses.
"""
from datetime import UTC, datetime

import psycopg
from pipeline.fetcher import collect_masterfilelist, sync_manifest
from pipeline.manifest import register_batch, transition_status
from pipeline.snapshot import SnapshotRow

# Distinct batch_ts per test: session-scoped Postgres persists rows across
# tests in the same session.
B_SYNC = datetime(2026, 8, 22, 0, 0, tzinfo=UTC)  # fresh registration
B_IDEM = datetime(2026, 8, 21, 0, 0, tzinfo=UTC)  # idempotent re-sync
B_GOLD = datetime(2026, 8, 20, 0, 0, tzinfo=UTC)  # gold_built replacement
B_FRESH = datetime(2026, 8, 19, 0, 0, tzinfo=UTC)  # fresh replacement
MD5_A = "a" * 32
MD5_B = "b" * 32


def row(batch_ts, md5):
    return SnapshotRow(
        batch_ts=batch_ts,
        url=f"http://gdelt/{batch_ts:%Y%m%d%H%M%S}.export.CSV.zip",
        size=1,
        md5=md5,
    )


def fetch_history(conn, batch_ts):
    with conn.cursor() as cur:
        cur.execute(
            "SELECT revision, status, source_md5 FROM bronze_manifest "
            "WHERE batch_ts = %s ORDER BY revision",
            (batch_ts,),
        )
        return cur.fetchall()


def advance_to_gold(conn, batch_ts, md5):
    register_batch(conn, batch_ts, row(batch_ts, md5).url, md5)
    for status in ("downloaded", "silverized", "gold_built"):
        transition_status(conn, batch_ts, md5, status)


def test_sync_registers_new_batches(postgres):
    with psycopg.connect(postgres) as conn:
        stats = sync_manifest(conn, [row(B_SYNC, MD5_A)])
    assert stats == {"registered": 1, "unchanged": 0, "replaced": 0}
    with psycopg.connect(postgres) as conn:
        assert fetch_history(conn, B_SYNC) == [(1, "new", MD5_A)]


def test_sync_idempotent_for_unchanged_md5(postgres):
    with psycopg.connect(postgres) as conn:
        sync_manifest(conn, [row(B_IDEM, MD5_A)])
        stats = sync_manifest(conn, [row(B_IDEM, MD5_A)])
        assert stats == {"registered": 0, "unchanged": 1, "replaced": 0}
        assert fetch_history(conn, B_IDEM) == [(1, "new", MD5_A)]


def test_sync_detects_replacement_of_gold_built_batch(postgres):
    """DoD: md5 change on a built batch → replacement event, history kept."""
    with psycopg.connect(postgres) as conn:
        advance_to_gold(conn, B_GOLD, MD5_A)
        stats = sync_manifest(conn, [row(B_GOLD, MD5_B)])
        assert stats == {"registered": 0, "unchanged": 0, "replaced": 1}
        assert fetch_history(conn, B_GOLD) == [
            (1, "replacement_detected", MD5_A),
            (2, "reprocess_required", MD5_B),
        ]


def test_sync_detects_replacement_of_fresh_batch(postgres):
    """Md5 change before download: new revision, old row untouched."""
    with psycopg.connect(postgres) as conn:
        sync_manifest(conn, [row(B_FRESH, MD5_A)])
        stats = sync_manifest(conn, [row(B_FRESH, MD5_B)])
        assert stats == {"registered": 0, "unchanged": 0, "replaced": 1}
        assert fetch_history(conn, B_FRESH) == [
            (1, "new", MD5_A),
            (2, "reprocess_required", MD5_B),
        ]


def test_collect_masterfilelist_archives_and_syncs(postgres):
    """DAG entrypoint: parse + window + snapshot archive + manifest sync."""
    snapshot_ts = datetime(2026, 8, 22, 12, 0, tzinfo=UTC)
    c1 = datetime(2026, 8, 22, 10, 0, tzinfo=UTC)
    c2 = datetime(2026, 8, 22, 10, 15, tzinfo=UTC)
    lines = [
        f"1 {MD5_A} http://gdelt/{c1:%Y%m%d%H%M%S}.export.CSV.zip",
        f"1 {MD5_B} http://gdelt/{c2:%Y%m%d%H%M%S}.export.CSV.zip",
        "1 deadbeef http://gdelt/20260822100000.mentions.CSV.zip",
    ]
    with psycopg.connect(postgres) as conn:
        stats = collect_masterfilelist(conn, lines, snapshot_ts, window_days=14)
        assert stats["parsed_rows"] == 2  # mentions line filtered out
        assert stats["windowed_rows"] == 2
        assert stats["snapshot_inserted"] == 2
        assert stats["registered"] == 2
        # both the snapshot archive and the manifest got the rows
        with conn.cursor() as cur:
            cur.execute(
                "SELECT count(*) FROM masterfilelist_snapshots WHERE snapshot_ts = %s",
                (snapshot_ts,),
            )
            assert cur.fetchone()[0] == 2
        assert fetch_history(conn, c1) == [(1, "new", MD5_A)]
        assert fetch_history(conn, c2) == [(1, "new", MD5_B)]
