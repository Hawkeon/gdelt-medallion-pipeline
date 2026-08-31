"""DQ checks (task 3.2 DoD): each check's pass/fail lands in
manifest.dq_status; duplicate-rate value pinned from live-bronze
measurement (0.00000000 over 42,213 rows / 40 batches, 2026-08-31).

run_dq_checks is pure (DataFrame in, dict out); record_dq_status persists
to manifest.dq_status (JSONB). Wiring tested through the real silver path.
"""
import hashlib
import io
import json
import zipfile
from datetime import UTC, datetime
from pathlib import Path

import psycopg
from minio import Minio
from pipeline.downloader import bronze_key
from pipeline.dq import MAX_ROWS_PER_BATCH, run_dq_checks
from pipeline.manifest import canonical_row, register_batch
from pipeline.silver import silver_batch

ACCESS_KEY = "gdetl"
SECRET_KEY = "gdetlsecret"
BUCKET = "bronze"

# Aug 11 is unused by every other test file (checked 2026-08-31).
D_S1 = datetime(2026, 8, 11, 0, 0, tzinfo=UTC)
D_S2 = datetime(2026, 8, 11, 0, 15, tzinfo=UTC)

ROW_D1 = "\t".join(
    [
        "111100011", "20250811", "202508", "2025", "2025.6164",
        "GOV", "GOVERNMENT", "USA", "", "", "", "", "GOV", "", "",
        "", "", "", "", "", "", "", "", "", "",
        "1", "010", "010", "01", "1", "3.5", "5", "2", "10", "1.5",
        "1", "Washington, District of Columbia, United States", "US", "USDC",
        "38.895", "-77.036", "531871",
        "1", "Washington, District of Columbia, United States", "US", "USDC",
        "38.895", "-77.036", "531871",
        "1", "Washington, District of Columbia, United States", "US", "USDC",
        "38.895", "-77.036", "531871",
        "20260811000000", "https://example.com/dq/1",
    ]
)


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
    buf = zipfile.ZipFile("/tmp/gdelt-dq-test.zip", "w", zipfile.ZIP_DEFLATED)
    buf.writestr("batch.export.CSV", "\n".join(rows) + "\n")
    buf.close()
    return Path("/tmp/gdelt-dq-test.zip").read_bytes()


def setup_bronze(minio_client: Minio, batch_ts, rows: list[str]) -> str:
    body = make_zip(rows)
    source_md5 = md5(body)
    minio_client.put_object(
        BUCKET, bronze_key(batch_ts, source_md5), io.BytesIO(body), length=len(body)
    )
    return source_md5


def test_run_dq_checks_reports_all_passed(postgres, minio, tmp_path):
    from pipeline.silverize import silverize_batch

    path = tmp_path / "ok.tsv"
    path.write_text(ROW_D1 + "\n")
    result = silverize_batch(path, D_S1)
    dq = run_dq_checks(result.df, result.column_count, result.schema_version)
    assert dq["schema"] == {
        "passed": True,
        "column_count": 58,
        "schema_version": "v2_58cols",
    }
    assert dq["row_count"]["passed"] is True
    assert dq["row_count"]["rows"] == 1
    assert dq["row_count"]["bounds"] == [1, MAX_ROWS_PER_BATCH]
    assert dq["within_batch_duplicates"]["passed"] is True
    assert dq["within_batch_duplicates"]["duplicate_rows"] == 0
    assert dq["within_batch_duplicates"]["allowed_rate"] == 0.0


def test_run_dq_checks_flags_duplicates_and_bounds(tmp_path):
    from pipeline.silverize import silverize_batch

    # 3 rows, GlobalEventID 111100011 twice -> duplicate_rows = 1.
    path = tmp_path / "dup.tsv"
    path.write_text("\n".join([ROW_D1, ROW_D1, ROW_D1.replace("111100011", "111100012", 1)]) + "\n")
    result = silverize_batch(path, D_S1)
    dq = run_dq_checks(result.df, result.column_count, result.schema_version)
    dup = dq["within_batch_duplicates"]
    assert dup["passed"] is False
    assert dup["duplicate_rows"] == 1
    assert dup["duplicate_rate"] == 1 / 3

    # Row-count bounds: empty df and unknown column count fail.
    empty = run_dq_checks(result.df.limit(0), result.column_count, result.schema_version)
    assert empty["row_count"]["passed"] is False
    assert empty["row_count"]["rows"] == 0
    unknown = run_dq_checks(result.df, 99, None)
    assert unknown["schema"] == {
        "passed": False,
        "column_count": 99,
        "schema_version": None,
    }


def test_dq_status_recorded_on_silverized_batch(postgres, minio, tmp_path):
    """Real silver path: silver_batch writes each check into dq_status."""
    minio_client = client(minio)
    make_bucket(minio_client)
    source_md5 = setup_bronze(minio_client, D_S1, [ROW_D1])
    with psycopg.connect(postgres) as conn:
        register_batch(conn, D_S1, f"http://gdelt/{D_S1:%Y%m%d%H%M%S}.zip", source_md5)
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE bronze_manifest SET status = 'downloaded' WHERE batch_ts = %s",
                (D_S1,),
            )
        outcome = silver_batch(conn, minio_client, BUCKET, D_S1, source_md5, tmp_path)
        assert outcome == "silverized"
        dq_status = canonical_row(conn, D_S1)["dq_status"]
    assert set(dq_status) == {"schema", "row_count", "within_batch_duplicates"}
    assert dq_status["schema"]["passed"] is True
    assert dq_status["schema"]["schema_version"] == "v2_58cols"
    assert dq_status["row_count"]["passed"] is True
    assert dq_status["within_batch_duplicates"]["passed"] is True


def test_dq_status_duplicate_batch_flagged_in_manifest(postgres, minio, tmp_path):
    minio_client = client(minio)
    make_bucket(minio_client)
    source_md5 = setup_bronze(minio_client, D_S2, [ROW_D1, ROW_D1])
    with psycopg.connect(postgres) as conn:
        register_batch(conn, D_S2, f"http://gdelt/{D_S2:%Y%m%d%H%M%S}.zip", source_md5)
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE bronze_manifest SET status = 'downloaded' WHERE batch_ts = %s",
                (D_S2,),
            )
        silver_batch(conn, minio_client, BUCKET, D_S2, source_md5, tmp_path)
        dq_status = canonical_row(conn, D_S2)["dq_status"]
    dup = dq_status["within_batch_duplicates"]
    assert dup["passed"] is False
    assert dup["duplicate_rows"] == 1
    assert dup["duplicate_rate"] == 0.5
    # dq_status is JSONB — round-trips through json.
    assert json.loads(json.dumps(dq_status)) == dq_status
