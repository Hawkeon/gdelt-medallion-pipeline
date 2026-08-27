"""Integration tests: snapshot collector writes to masterfilelist_snapshots.

Uses the real migrations SQL via the session-scoped `postgres` fixture.
"""
from datetime import UTC, datetime

import psycopg
from pipeline.snapshot import SnapshotRow, insert_snapshot

SNAPSHOT_TS = datetime(2026, 8, 27, 12, 0, 0, tzinfo=UTC)


def _rows():
    return [
        SnapshotRow(
            batch_ts=datetime(2026, 8, 27, 11, 45, 0, tzinfo=UTC),
            url="http://data.gdeltproject.org/gdeltv2/20260827114500.export.CSV.zip",
            size=100,
            md5="a" * 32,
        ),
        SnapshotRow(
            batch_ts=datetime(2026, 8, 27, 11, 30, 0, tzinfo=UTC),
            url="http://data.gdeltproject.org/gdeltv2/20260827113000.export.CSV.zip",
            size=200,
            md5="b" * 32,
        ),
    ]


def test_insert_snapshot_persists_rows(postgres):
    with psycopg.connect(postgres) as conn:
        inserted = insert_snapshot(conn, SNAPSHOT_TS, _rows())
        count = conn.execute(
            "SELECT count(*) FROM masterfilelist_snapshots WHERE snapshot_ts = %s",
            (SNAPSHOT_TS,),
        ).fetchone()[0]
    assert inserted == 2
    assert count == 2


def test_insert_snapshot_is_idempotent_per_snapshot_ts(postgres):
    """Same snapshot_ts twice (retry) must not duplicate rows — PK dedup."""
    with psycopg.connect(postgres) as conn:
        insert_snapshot(conn, SNAPSHOT_TS, _rows())
        inserted = insert_snapshot(conn, SNAPSHOT_TS, _rows())
        count = conn.execute(
            "SELECT count(*) FROM masterfilelist_snapshots WHERE snapshot_ts = %s",
            (SNAPSHOT_TS,),
        ).fetchone()[0]
    assert inserted == 0
    assert count == 2


def test_different_snapshots_accumulate_same_batch_rows(postgres):
    """Same batch across different snapshot_ts — both rows kept (that is the
    point: archive every 15 min)."""
    later = datetime(2026, 8, 27, 12, 15, 0, tzinfo=UTC)
    with psycopg.connect(postgres) as conn:
        insert_snapshot(conn, SNAPSHOT_TS, _rows())
        insert_snapshot(conn, later, _rows())
        count = conn.execute(
            "SELECT count(*) FROM masterfilelist_snapshots "
            "WHERE snapshot_ts IN (%s, %s)",
            (SNAPSHOT_TS, later),
        ).fetchone()[0]
    assert count == 4
