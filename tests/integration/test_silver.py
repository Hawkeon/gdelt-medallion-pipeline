"""Silver table tests (task 2.3 DoD): partition, append, idempotency,
fingerprint across 3 reruns, DuckDB read.

Bronze objects are real zips (zipfile of a GDELT TSV with real rows) at
the content-addressed bronze_key path; manifest rows are forged to
'downloaded' (raw UPDATE, same pattern as task 1.7 tests).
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
from pipeline.silver import (
    fingerprint_parquet,
    run_silver,
    select_silverable_batches,
    silver_batch,
)

ACCESS_KEY = "gdetl"
SECRET_KEY = "gdetlsecret"
BUCKET = "bronze"

# Aug 14 is unused by every other test file (checked 2026-08-29).
# Each test uses a fresh batch_ts — reusing one would create a second
# revision-1 manifest row for a different md5 and make DISTINCT ON ambiguous.
B_S1 = datetime(2026, 8, 14, 0, 0, tzinfo=UTC)
B_S2 = datetime(2026, 8, 14, 0, 15, tzinfo=UTC)
B_S3 = datetime(2026, 8, 14, 0, 30, tzinfo=UTC)
WINDOW = (datetime(2026, 8, 14, 0, 0, tzinfo=UTC), datetime(2026, 8, 14, 1, 0, tzinfo=UTC))

ROW_A = "\t".join(
    [
        "111000001", "20250814", "202508", "2025", "2025.6192",
        "GOV", "GOVERNMENT", "USA", "", "", "", "", "GOV", "", "",
        "", "", "", "", "", "", "", "", "", "",
        "1", "010", "010", "01", "1", "3.5", "10", "2", "10", "1.5",
        "1", "Washington, District of Columbia, United States", "US", "USDC",
        "38.895", "-77.036", "531871",
        "1", "Washington, District of Columbia, United States", "US", "USDC",
        "38.895", "-77.036", "531871",
        "1", "Washington, District of Columbia, United States", "US", "USDC",
        "38.895", "-77.036", "531871",
        "20260814000000", "https://example.com/silver/a",
    ]
)
ROW_B = "\t".join(
    [
        "111000002", "20250814", "202508", "2025", "2025.6192",
        "BUS", "BANK", "USA", "", "", "", "", "BUS", "", "",
        "", "", "", "", "", "", "", "", "", "",
        "1", "040", "040", "04", "2", "-2.0", "5", "1", "5", "-1.25",
        "1", "New York, New York, United States", "US", "USNY",
        "40.714", "-74.006", "5128581",
        "1", "New York, New York, United States", "US", "USNY",
        "40.714", "-74.006", "5128581",
        "1", "New York, New York, United States", "US", "USNY",
        "40.714", "-74.006", "5128581",
        "20260814001500", "https://example.com/silver/b",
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
    buf = zipfile.ZipFile(
        "/tmp/gdelt-silver-test.zip", "w", zipfile.ZIP_DEFLATED
    )
    buf.writestr("batch.export.CSV", "\n".join(rows) + "\n")
    buf.close()
    return Path("/tmp/gdelt-silver-test.zip").read_bytes()


def upload_bronze_zip(minio_client: Minio, batch_ts, rows: list[str]) -> str:
    body = make_zip(rows)
    key = bronze_key(batch_ts, md5(body))
    minio_client.put_object(BUCKET, key, io.BytesIO(body), length=len(body))
    return md5(body)


def forge_downloaded(conn, batch_ts, source_md5):
    register_batch(conn, batch_ts, f"http://gdelt/{batch_ts:%Y%m%d%H%M%S}.zip", source_md5)
    with conn.cursor() as cur:
        cur.execute(
            "UPDATE bronze_manifest SET status = 'downloaded' WHERE batch_ts = %s",
            (batch_ts,),
        )


def setup_batch(conn, minio_client, batch_ts, rows) -> str:
    source_md5 = upload_bronze_zip(minio_client, batch_ts, rows)
    forge_downloaded(conn, batch_ts, source_md5)
    return source_md5


def test_silver_batch_writes_partitioned_parquet_and_marks_silverized(
    postgres, minio, tmp_path
):
    minio_client = client(minio)
    make_bucket(minio_client)
    with psycopg.connect(postgres) as conn:
        source_md5 = setup_batch(conn, minio_client, B_S1, [ROW_A])
        outcome = silver_batch(conn, minio_client, BUCKET, B_S1, source_md5, tmp_path)
        assert outcome == "silverized"
        assert canonical_row(conn, B_S1)["status"] == "silverized"
    # filter to THIS batch: other test files leave silver objects too
    suffix = f"{B_S1:%Y%m%d%H%M%S}-{source_md5[:8]}.parquet"
    objs = [
        o.object_name
        for o in minio_client.list_objects(BUCKET, prefix="silver/events/", recursive=True)
        if o.object_name.endswith(suffix)
    ]
    assert len(objs) == 1
    assert objs[0].startswith("silver/events/event_date=2025-08-14/")
    assert objs[0].endswith(".parquet")


def test_manifest_prefilter_skips_silverized_batches(postgres, minio, tmp_path):
    minio_client = client(minio)
    make_bucket(minio_client)
    with psycopg.connect(postgres) as conn:
        md5_a = setup_batch(conn, minio_client, B_S1, [ROW_A])
        md5_b = setup_batch(conn, minio_client, B_S2, [ROW_B])
        due_before = [b["batch_ts"] for b in select_silverable_batches(conn, *WINDOW)]
        assert sorted(due_before) == sorted([B_S1, B_S2])
        first = run_silver(conn, minio_client, BUCKET, tmp_path, *WINDOW)
        assert first["silverized"] == 2
        assert select_silverable_batches(conn, *WINDOW) == []
        second = run_silver(conn, minio_client, BUCKET, tmp_path, *WINDOW)
        assert second["silverized"] == 0  # pre-filter: nothing re-written
    # filter to THIS test's two batches — other test files leave silver objects
    own_suffixes = (
        f"{B_S1:%Y%m%d%H%M%S}-{md5_a[:8]}.parquet",
        f"{B_S2:%Y%m%d%H%M%S}-{md5_b[:8]}.parquet",
    )
    objs = [
        o.object_name
        for o in minio_client.list_objects(BUCKET, prefix="silver/events/", recursive=True)
        if any(o.object_name.endswith(s) for s in own_suffixes)
    ]
    assert len(objs) == 2  # one file per batch, no duplicates on rerun
    # both batches' files carry their own md5 in the name — no overwrite
    keys = sorted(objs)
    assert md5_a[:8] in keys[0] and md5_b[:8] in keys[1]


def test_fingerprint_identical_across_three_reruns(postgres, minio, tmp_path):
    minio_client = client(minio)
    make_bucket(minio_client)
    with psycopg.connect(postgres) as conn:
        setup_batch(conn, minio_client, B_S1, [ROW_A])
        setup_batch(conn, minio_client, B_S2, [ROW_B])
        expected = {
            "row_count": 2,
            "distinct_global_event_ids": 2,
            "sum_num_mentions": 15,
            # duckdb reads parquet timestamps as naive UTC
            "max_batch_ts": datetime(2026, 8, 14, 0, 15),
        }
        fingerprints = []
        for _ in range(3):
            run_silver(conn, minio_client, BUCKET, tmp_path, *WINDOW)
            fingerprints.append(fingerprint_parquet(tmp_path))
        assert fingerprints[0] == expected
        assert fingerprints == [fingerprints[0]] * 3  # 3× rerun identical


def test_fingerprint_counts_distinct_ids_and_sums_mentions(postgres, minio, tmp_path):
    minio_client = client(minio)
    make_bucket(minio_client)
    # same event id twice (duplicate row) — distinct count stays 1
    with psycopg.connect(postgres) as conn:
        setup_batch(conn, minio_client, B_S3, [ROW_A, ROW_A])
        run_silver(conn, minio_client, BUCKET, tmp_path, *WINDOW)
        fp = fingerprint_parquet(tmp_path)
    assert fp["row_count"] == 2
    assert fp["distinct_global_event_ids"] == 1
    assert fp["sum_num_mentions"] == 20
