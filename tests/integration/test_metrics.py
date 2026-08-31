"""Pipeline metrics (task 3.4 DoD): all metric fields recorded per run.

Table: pipeline_metrics (migrations/001_initial.sql) — one row per
(run_ts, stage); freshness/lag/duration in seconds, drop_rate 0..1.
record_metrics validates field names and upserts on (run_ts, stage);
collect_manifest_metrics derives freshness/drop_rate/lag/quarantine_row_count/
batch_status_counts from bronze_manifest + quarantine.
"""
from datetime import UTC, datetime

import psycopg
import pytest
from pipeline.manifest import register_batch, transition_status
from pipeline.metrics import collect_manifest_metrics, fetch_metrics, record_metrics

# Aug 9 is unused by every other test file (checked 2026-08-31).
M_S1 = datetime(2026, 8, 9, 0, 0, tzinfo=UTC)
M_S2 = datetime(2026, 8, 9, 0, 15, tzinfo=UTC)
M_S3 = datetime(2026, 8, 9, 0, 30, tzinfo=UTC)

# One run_ts per test — the table persists across pytest sessions, so a
# shared run_ts would leak metrics between tests and reruns.
RUN_1 = datetime(2026, 8, 9, 1, 0, tzinfo=UTC)
RUN_2 = datetime(2026, 8, 9, 1, 15, tzinfo=UTC)
RUN_3 = datetime(2026, 8, 9, 1, 30, tzinfo=UTC)
RUN_4 = datetime(2026, 8, 9, 1, 45, tzinfo=UTC)

ALL_FIELDS = {
    "freshness": 12.5,
    "drop_rate": 0.25,
    "lag": 60.0,
    "download_bytes": 1048576,
    "download_duration": 1.5,
    "silver_row_count": 42,
    "gold_row_count": 40,
    "quarantine_row_count": 2,
    "schema_version": "v2_58cols",
    "batch_status_counts": {"new": 1, "downloaded": 2},
}


def test_all_fields_recorded_per_run(postgres):
    with psycopg.connect(postgres) as conn:
        record_metrics(conn, RUN_1, "download", ALL_FIELDS)
        rows = fetch_metrics(conn, RUN_1)
    assert len(rows) == 1
    row = rows[0]
    assert row["stage"] == "download"
    for field, value in ALL_FIELDS.items():
        assert row[field] == value, field


def test_metrics_partitioned_by_stage(postgres):
    with psycopg.connect(postgres) as conn:
        record_metrics(conn, RUN_2, "download", {"download_bytes": 100})
        record_metrics(conn, RUN_2, "silver", {"silver_row_count": 7})
        rows = fetch_metrics(conn, RUN_2)
    by_stage = {r["stage"]: r for r in rows}
    assert set(by_stage) == {"download", "silver"}
    assert by_stage["download"]["download_bytes"] == 100
    assert by_stage["download"]["silver_row_count"] is None
    assert by_stage["silver"]["silver_row_count"] == 7


def test_unknown_field_rejected(postgres):
    with psycopg.connect(postgres) as conn:
        with pytest.raises(ValueError, match="bogus_field"):
            record_metrics(conn, RUN_3, "download", {"bogus_field": 1})


def test_rerun_upserts_latest_value_wins(postgres):
    with psycopg.connect(postgres) as conn:
        record_metrics(conn, RUN_4, "download", {"download_bytes": 100})
        record_metrics(conn, RUN_4, "download", {"download_bytes": 200})
        rows = fetch_metrics(conn, RUN_4)
    assert len(rows) == 1
    assert rows[0]["download_bytes"] == 200


def _ensure_status(conn, batch_ts, md5, target):
    """Transition only when needed — statuses persist across sessions."""
    from pipeline.manifest import canonical_row

    row = canonical_row(conn, batch_ts)
    if row is not None and row["status"] != target:
        transition_status(conn, batch_ts, md5, target)


def test_collect_manifest_metrics(postgres):
    with psycopg.connect(postgres) as conn:
        register_batch(conn, M_S1, "http://gdelt/a.zip", "a" * 32)
        register_batch(conn, M_S2, "http://gdelt/b.zip", "b" * 32)
        register_batch(conn, M_S3, "http://gdelt/c.zip", "c" * 32)
        _ensure_status(conn, M_S1, "a" * 32, "downloaded")
        _ensure_status(conn, M_S2, "b" * 32, "downloaded")
        _ensure_status(conn, M_S3, "c" * 32, "permanently_missing")
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO quarantine (batch_ts, _row_hash, raw_row, reason) "
                "VALUES (%s, %s, %s, %s) ON CONFLICT DO NOTHING",
                (M_S1, "h" * 64, "raw", "test"),
            )
        conn.commit()
        metrics = collect_manifest_metrics(conn, since=M_S1, until=M_S3)
    assert metrics["drop_rate"] == 1 / 3
    assert metrics["quarantine_row_count"] == 1
    assert metrics["batch_status_counts"] == {"downloaded": 2, "permanently_missing": 1}
    # lag/freshness: seconds since the Aug 9 fixtures — positive, finite.
    assert 0 < metrics["lag"] < 1e8
    assert 0 < metrics["freshness"] < 1e8
