"""Schema-drift auto-event (task 3.5 DoD): unknown column count generates
a structured schema_drift event while subsequent batches continue
(spec rule 7 — quarantine + schema_drift event + pipeline continues;
automates the ADR-004 runbook).

Table: schema_drift_events (migrations/002_schema_drift.sql), PK
(batch_ts, column_count) — reprocessing the same drift batch never
duplicates events. record_schema_drift is wired into the silver path.
"""
import hashlib
import io
import zipfile
from datetime import UTC, datetime
from pathlib import Path

import psycopg
from minio import Minio
from pipeline.downloader import bronze_key
from pipeline.manifest import canonical_row, register_batch
from pipeline.silver import run_silver, silver_batch

ACCESS_KEY = "gdetl"
SECRET_KEY = "gdetlsecret"
BUCKET = "bronze"

# Aug 8 is unused by every other test file (checked 2026-08-31).
DRIFT_BAD = datetime(2026, 8, 8, 0, 0, tzinfo=UTC)
DRIFT_GOOD = datetime(2026, 8, 8, 0, 15, tzinfo=UTC)

ROW_58 = "\t".join(
    [
        "111080001", "20250808", "202508", "2025", "2025.6164",
        "GOV", "GOVERNMENT", "USA", "", "", "", "", "GOV", "", "",
        "", "", "", "", "", "", "", "", "", "",
        "1", "010", "010", "01", "1", "3.5", "5", "2", "10", "1.5",
        "1", "Washington, District of Columbia, United States", "US", "USDC",
        "38.895", "-77.036", "531871",
        "1", "Washington, District of Columbia, United States", "US", "USDC",
        "38.895", "-77.036", "531871",
        "1", "Washington, District of Columbia, United States", "US", "USDC",
        "38.895", "-77.036", "531871",
        "20260808000000", "https://example.com/drift/1",
    ]
)
ROW_57 = "\t".join(ROW_58.split("\t")[:57])  # unknown count in the registry


def md5(body: bytes) -> str:
    return hashlib.md5(body).hexdigest()


def client(endpoint: str) -> Minio:
    return Minio(
        endpoint.replace("http://", ""),
        access_key=ACCESS_KEY,
        secret_key=SECRET_KEY,
        secure=False,
    )


def make_bucket(minio_client: Minio) -> None:
    if not minio_client.bucket_exists(BUCKET):
        minio_client.make_bucket(BUCKET)


def make_zip(rows: list[str]) -> bytes:
    buf = zipfile.ZipFile("/tmp/gdelt-drift-test.zip", "w", zipfile.ZIP_DEFLATED)
    buf.writestr("batch.export.CSV", "\n".join(rows) + "\n")
    buf.close()
    return Path("/tmp/gdelt-drift-test.zip").read_bytes()


def setup_bronze(minio_client: Minio, batch_ts, rows: list[str]) -> str:
    body = make_zip(rows)
    source_md5 = md5(body)
    minio_client.put_object(
        BUCKET, bronze_key(batch_ts, source_md5), io.BytesIO(body), length=len(body)
    )
    return source_md5


def _drift_rows(conn):
    with conn.cursor() as cur:
        cur.execute(
            "SELECT batch_ts, column_count, reason, known_counts "
            "FROM schema_drift_events ORDER BY batch_ts"
        )
        return cur.fetchall()


def test_schema_drift_event_recorded_and_deduped(postgres):
    from pipeline.drift import record_schema_drift

    with psycopg.connect(postgres) as conn:
        inserted = record_schema_drift(conn, DRIFT_BAD, 57)
        again = record_schema_drift(conn, DRIFT_BAD, 57)  # reprocess
        rows = _drift_rows(conn)
    assert inserted is True
    assert again is False
    assert len(rows) == 1
    batch_ts, column_count, reason, known_counts = rows[0]
    assert batch_ts == DRIFT_BAD
    assert column_count == 57
    assert reason == "unknown_schema_cols=57"
    assert 58 in known_counts and 61 in known_counts


def test_unknown_batch_emits_drift_and_pipeline_continues(postgres, minio, tmp_path):
    """DoD: unknown-col batch generates drift event while the next batch
    still silverizes in the same run_silver pass."""
    minio_client = client(minio)
    make_bucket(minio_client)
    bad_md5 = setup_bronze(minio_client, DRIFT_BAD, [ROW_57])
    good_md5 = setup_bronze(minio_client, DRIFT_GOOD, [ROW_58])
    with psycopg.connect(postgres) as conn:
        register_batch(conn, DRIFT_BAD, "http://gdelt/bad.zip", bad_md5)
        register_batch(conn, DRIFT_GOOD, "http://gdelt/good.zip", good_md5)
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE bronze_manifest SET status = 'downloaded' "
                "WHERE batch_ts IN (%s, %s)",
                (DRIFT_BAD, DRIFT_GOOD),
            )
        counts = run_silver(
            conn, minio_client, BUCKET, tmp_path, since=DRIFT_BAD, until=DRIFT_GOOD
        )
        rows = _drift_rows(conn)
        good = canonical_row(conn, DRIFT_GOOD)
        bad = canonical_row(conn, DRIFT_BAD)
    assert counts == {"silverized": 1, "failed": 1}
    assert len(rows) == 1 and rows[0][1] == 57
    assert good["status"] == "silverized"
    assert bad["status"] == "failed"


def test_silver_batch_direct_drift_path(postgres, minio, tmp_path):
    """Direct silver_batch on an unknown batch: quarantine + drift event +
    failed outcome (no drift table pre-exists — ensure path)."""
    minio_client = client(minio)
    make_bucket(minio_client)
    bad_md5 = setup_bronze(minio_client, DRIFT_BAD, [ROW_57])
    with psycopg.connect(postgres) as conn:
        register_batch(conn, DRIFT_BAD, "http://gdelt/bad.zip", bad_md5)
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE bronze_manifest SET status = 'downloaded' WHERE batch_ts = %s",
                (DRIFT_BAD,),
            )
        outcome = silver_batch(conn, minio_client, BUCKET, DRIFT_BAD, bad_md5, tmp_path)
        with conn.cursor() as cur:
            cur.execute(
                "SELECT count(*) FROM quarantine WHERE batch_ts = %s", (DRIFT_BAD,)
            )
            quarantined = cur.fetchone()[0]
    assert outcome == "failed"
    assert quarantined == 1
