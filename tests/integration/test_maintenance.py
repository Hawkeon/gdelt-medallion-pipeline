"""Maintenance job tests (task 2.5 DoD): rewrite_data_files reduces file
count; delete_orphan_files cleans objects left by a killed write; snapshot
expiration removes old masterfilelist_snapshots rows.

Compaction and orphan cleanup are window-scoped: only objects whose batch
ident falls inside (since, until] are touched, so other test files' days
(Aug 13/14, Aug 15-29) are never swept.
"""
import hashlib
import io
import zipfile
from datetime import UTC, datetime, timedelta
from pathlib import Path

import duckdb
import psycopg
from minio import Minio
from pipeline.downloader import bronze_key
from pipeline.maintenance import (
    delete_orphan_files,
    expire_snapshots,
    rewrite_data_files,
)
from pipeline.manifest import register_batch
from pipeline.silver import run_silver

ACCESS_KEY = "gdetl"
SECRET_KEY = "gdetlsecret"
BUCKET = "bronze"

# Aug 12 is unused by every other test file (checked 2026-08-31).
# Fresh batch_ts per test: reusing one would create a second revision-1
# manifest row for a different md5 and make DISTINCT ON ambiguous.
M_S1 = datetime(2026, 8, 12, 0, 0, tzinfo=UTC)
M_S2 = datetime(2026, 8, 12, 0, 15, tzinfo=UTC)
M_S3 = datetime(2026, 8, 12, 0, 30, tzinfo=UTC)
M_S4 = datetime(2026, 8, 12, 0, 45, tzinfo=UTC)
M_OUT = datetime(2026, 8, 12, 1, 15, tzinfo=UTC)  # never registered in manifest
WINDOW = (datetime(2026, 8, 12, 0, 0, tzinfo=UTC), datetime(2026, 8, 12, 2, 0, tzinfo=UTC))


def _row(geid: str, num_mentions: str) -> str:
    """58-col GDELT row, SQLDATE 20250812 -> event_date partition 2025-08-12."""
    return "\t".join(
        [
            geid, "20250812", "202508", "2025", "2025.6178",
            "GOV", "GOVERNMENT", "USA", "", "", "", "", "GOV", "", "",
            "", "", "", "", "", "", "", "", "", "",
            "1", "010", "010", "01", "1", "3.5", num_mentions, "2", "10", "1.5",
            "1", "Washington, District of Columbia, United States", "US", "USDC",
            "38.895", "-77.036", "531871",
            "1", "Washington, District of Columbia, United States", "US", "USDC",
            "38.895", "-77.036", "531871",
            "1", "Washington, District of Columbia, United States", "US", "USDC",
            "38.895", "-77.036", "531871",
            "20260812000000", f"https://example.com/maint/{geid}",
        ]
    )


ROW_M1 = _row("111200001", "5")
ROW_M2 = _row("111200002", "5")
ROW_M3 = _row("111200003", "5")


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
        "/tmp/gdelt-maintenance-test.zip", "w", zipfile.ZIP_DEFLATED
    )
    buf.writestr("batch.export.CSV", "\n".join(rows) + "\n")
    buf.close()
    return Path("/tmp/gdelt-maintenance-test.zip").read_bytes()


def setup_silverized(conn, minio_client, batch_ts, rows, tmp_path) -> str:
    """Real path: bronze zip -> manifest 'downloaded' -> run_silver."""
    body = make_zip(rows)
    source_md5 = md5(body)
    key = bronze_key(batch_ts, source_md5)
    minio_client.put_object(BUCKET, key, io.BytesIO(body), length=len(body))
    register_batch(
        conn, batch_ts, f"http://gdelt/{batch_ts:%Y%m%d%H%M%S}.zip", source_md5
    )
    with conn.cursor() as cur:
        cur.execute(
            "UPDATE bronze_manifest SET status = 'downloaded' WHERE batch_ts = %s",
            (batch_ts,),
        )
    run_silver(conn, minio_client, BUCKET, tmp_path, *WINDOW)
    return source_md5


def partition_files(minio_client, partition: str) -> list[str]:
    return [
        o.object_name
        for o in minio_client.list_objects(BUCKET, prefix=f"{partition}/", recursive=False)
    ]


def test_rewrite_data_files_compacts_partition(postgres, minio, tmp_path):
    """3 batches in one event_date partition -> 1 compacted file, same rows."""
    minio_client = client(minio)
    make_bucket(minio_client)
    with psycopg.connect(postgres) as conn:
        for batch_ts, row in ((M_S1, ROW_M1), (M_S2, ROW_M2), (M_S3, ROW_M3)):
            setup_silverized(conn, minio_client, batch_ts, [row], tmp_path)
    partition = "silver/events/event_date=2025-08-12"
    before = partition_files(minio_client, partition)
    assert len(before) == 3

    result = rewrite_data_files(minio_client, BUCKET, tmp_path, *WINDOW)
    assert result == {"partitions_compacted": 1}

    after = partition_files(minio_client, partition)
    assert len(after) == 1
    assert after[0].rsplit("/", 1)[-1].startswith("compacted-")

    # Content preserved: fetch the compacted file and read it back.
    fname = after[0].rsplit("/", 1)[-1]
    verify = tmp_path / "verify" / "event_date=2025-08-12"
    verify.mkdir(parents=True, exist_ok=True)
    minio_client.fget_object(BUCKET, after[0], str(verify / fname))
    row = duckdb.sql(
        """
        SELECT count(*),
               count(DISTINCT "GlobalEventID"),
               min("event_date")::VARCHAR
        FROM read_parquet(?, hive_partitioning=true)
        """,
        params=[str(tmp_path / "verify" / "**" / "*.parquet")],
    ).fetchone()
    assert row[0] == 3
    assert row[1] == 3
    assert row[2] == "2025-08-12"  # partition column recovered from hive path


def test_expire_snapshots_removes_rows_beyond_retention(postgres):
    old = datetime.now(UTC) - timedelta(days=400)
    recent = datetime.now(UTC) - timedelta(days=1)
    with psycopg.connect(postgres) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO masterfilelist_snapshots (snapshot_ts, batch_ts, url) "
                "VALUES (%s, %s, %s), (%s, %s, %s)",
                (old, M_S1, "http://gdelt/old", recent, M_S1, "http://gdelt/recent"),
            )
        deleted = expire_snapshots(conn, retention_days=30)
        assert deleted == 1
        with conn.cursor() as cur:
            cur.execute(
                "SELECT count(*) FROM masterfilelist_snapshots WHERE snapshot_ts = %s",
                (old,),
            )
            assert cur.fetchone()[0] == 0
            cur.execute(
                "SELECT count(*) FROM masterfilelist_snapshots WHERE snapshot_ts = %s",
                (recent,),
            )
            assert cur.fetchone()[0] == 1


def test_delete_orphan_files_cleans_unreferenced_objects(postgres, minio, tmp_path):
    """Killed-write leftovers (objects with no matching manifest row) are
    deleted; live objects and compacted files are kept."""
    minio_client = client(minio)
    make_bucket(minio_client)
    with psycopg.connect(postgres) as conn:
        source_md5 = setup_silverized(conn, minio_client, M_S4, [ROW_M1], tmp_path)

        # Bogus objects: fake bronze md5 for M_S4, fake silver prefix for M_S4,
        # and a full batch (bronze + silver) whose batch_ts is not in manifest.
        bogus_bronze_md5 = (
            f"batch_ts={M_S4:%Y%m%d%H%M%S}/{'f' * 32}/"
            f"{M_S4:%Y%m%d%H%M%S}.export.CSV.zip"
        )
        bogus_silver = (
            f"silver/events/event_date=2025-08-12/{M_S4:%Y%m%d%H%M%S}-{'e' * 8}.parquet"
        )
        bogus_out_bronze = (
            f"batch_ts={M_OUT:%Y%m%d%H%M%S}/{'0' * 32}/"
            f"{M_OUT:%Y%m%d%H%M%S}.export.CSV.zip"
        )
        bogus_out_silver = (
            f"silver/events/event_date=2025-08-12/{M_OUT:%Y%m%d%H%M%S}-{'0' * 8}.parquet"
        )
        compacted = "silver/events/event_date=2025-08-12/compacted-12345678.parquet"
        for key in (bogus_bronze_md5, bogus_silver, bogus_out_bronze, bogus_out_silver, compacted):
            minio_client.put_object(BUCKET, key, io.BytesIO(b"junk"), length=4)

        result = delete_orphan_files(conn, minio_client, BUCKET, *WINDOW)
        assert result == {"deleted": 4}

    # Bogus gone.
    for key in (bogus_bronze_md5, bogus_silver, bogus_out_bronze, bogus_out_silver):
        objs = [
            o.object_name
            for o in minio_client.list_objects(
                BUCKET, prefix=key.rsplit("/", 1)[0] + "/", recursive=True
            )
            if o.object_name == key
        ]
        assert objs == [], f"orphan not deleted: {key}"
    # Live bronze + silver survive; compacted files are not batch-ident so
    # orphan cleanup leaves them alone (compaction owns their lifecycle).
    assert any(
        o.object_name == bronze_key(M_S4, source_md5)
        for o in minio_client.list_objects(BUCKET, prefix="batch_ts=", recursive=True)
    )
    silver_live = [
        o.object_name
        for o in minio_client.list_objects(BUCKET, prefix="silver/events/", recursive=True)
        if f"{M_S4:%Y%m%d%H%M%S}-{source_md5[:8]}.parquet" in o.object_name
    ]
    assert len(silver_live) == 1
    assert any(
        o.object_name == compacted
        for o in minio_client.list_objects(BUCKET, prefix="silver/events/", recursive=True)
    )
