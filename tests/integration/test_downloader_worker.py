"""Integration tests for pipeline.downloader (task 1.4 DoD).

DoD: 404/5xx distinction, md5 mismatch, crash-recovery, and grace-period
state transition tests pass. Postgres = manifest state; MinIO = Bronze
objects (same fixtures the compose stack uses).
"""
import asyncio
import hashlib
from datetime import UTC, datetime, timedelta
from pathlib import Path

import psycopg
from minio import Minio
from pipeline.downloader import DownloadConfig, bronze_key, process_batch
from pipeline.manifest import canonical_row, record_replacement, register_batch

ACCESS_KEY = "gdetl"
SECRET_KEY = "gdetlsecret"
BUCKET = "bronze"

# Distinct batch_ts per test: session-scoped fixtures persist across tests.
B_404 = datetime(2026, 8, 18, 0, 0, tzinfo=UTC)
B_5XX = datetime(2026, 8, 18, 0, 15, tzinfo=UTC)
B_BAD = datetime(2026, 8, 18, 0, 30, tzinfo=UTC)
B_OK = datetime(2026, 8, 18, 0, 45, tzinfo=UTC)
B_CRASH = datetime(2026, 8, 18, 1, 0, tzinfo=UTC)
B_GRACE = datetime(2026, 8, 18, 1, 15, tzinfo=UTC)
B_REPRO = datetime(2026, 8, 18, 1, 30, tzinfo=UTC)
B_BIG = datetime(2026, 8, 18, 1, 45, tzinfo=UTC)
NOW = datetime(2026, 8, 27, 12, 0, tzinfo=UTC)
MD5_A = "a" * 32
MD5_B = "b" * 32
URL = "http://gdelt/{ts}.export.CSV.zip"
BODY = b"fake-export-csv-zip-bytes"
# 6 MiB — above minio-py's 5 MiB default part_size, so a multipart upload
# would produce a composite etag (md5-of-part-md5s-N), not the source md5.
BIG_BODY = b"\x00" * (6 * 1024 * 1024)


def md5(body):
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


def register(conn, batch_ts, source_md5):
    register_batch(conn, batch_ts, URL.format(ts=f"{batch_ts:%Y%m%d%H%M%S}"), source_md5)
    return canonical_row(conn, batch_ts)


def fetch_always(status, body=BODY):
    """Fake fetch: write body to dest, return status, count calls."""
    calls = []

    async def _fetch(session, url, dest, timeout_s):
        calls.append(url)
        Path(dest).write_bytes(body)
        return status

    return _fetch, calls


def fetch_boom_once_then_ok(body=BODY):
    """Fake fetch: first call dies mid-write (crash), then works."""
    calls = []

    async def _fetch(session, url, dest, timeout_s):
        calls.append(url)
        if len(calls) == 1:
            Path(dest).write_bytes(b"partial-bytes")
            raise OSError("connection reset")
        Path(dest).write_bytes(body)
        return 200

    return _fetch, calls


CONFIG = DownloadConfig(
    bucket=BUCKET,
    max_retries=2,
    retry_backoff_s=0.0,
    publish_grace_s=4 * 3600,
    permanently_missing_s=7 * 24 * 3600,
)


def run(conn, minio_client, batch, fetch, config=CONFIG):
    return asyncio.run(process_batch(conn, minio_client, config, batch, NOW, fetch=fetch))


def test_404_stays_new_no_retry(postgres, minio):
    minio_client = client(minio)
    make_bucket(minio_client)
    with psycopg.connect(postgres) as conn:
        batch = register(conn, B_404, MD5_A)
        fake, calls = fetch_always(404)
        result = run(conn, minio_client, batch, fake)
        assert result == "pending"
        assert len(calls) == 1  # not-published: no retry, wait next cycle
        assert canonical_row(conn, B_404)["status"] == "new"


def test_5xx_retries_then_fails(postgres, minio):
    minio_client = client(minio)
    make_bucket(minio_client)
    with psycopg.connect(postgres) as conn:
        batch = register(conn, B_5XX, MD5_A)
        fake, calls = fetch_always(503)
        result = run(conn, minio_client, batch, fake)
        assert result == "failed"
        assert len(calls) == CONFIG.max_retries
        assert canonical_row(conn, B_5XX)["status"] == "failed"


def test_md5_mismatch_fails_and_leaves_no_object(postgres, minio):
    minio_client = client(minio)
    make_bucket(minio_client)
    with psycopg.connect(postgres) as conn:
        batch = register(conn, B_BAD, MD5_B)  # body md5 != MD5_B
        fake, calls = fetch_always(200)
        result = run(conn, minio_client, batch, fake)
        assert result == "failed"
        assert len(calls) == CONFIG.max_retries
        assert canonical_row(conn, B_BAD)["status"] == "failed"
        assert not _object_exists(minio_client, bronze_key(B_BAD, MD5_B))


def test_success_verifies_and_commits_downloaded(postgres, minio):
    minio_client = client(minio)
    make_bucket(minio_client)
    with psycopg.connect(postgres) as conn:
        batch = register(conn, B_OK, md5(BODY))
        fake, calls = fetch_always(200)
        result = run(conn, minio_client, batch, fake)
        assert result == "downloaded"
        assert len(calls) == 1
        # rule 4: status committed only after verified object exists
        final = bronze_key(B_OK, md5(BODY))
        assert _object_exists(minio_client, final)
        assert canonical_row(conn, B_OK)["status"] == "downloaded"
        # no _pending leftovers
        assert _pending_keys(minio_client) == []


def test_crash_recovery_rerun_completes(postgres, minio):
    minio_client = client(minio)
    make_bucket(minio_client)
    with psycopg.connect(postgres) as conn:
        batch = register(conn, B_CRASH, md5(BODY))
        fake, calls = fetch_boom_once_then_ok()
        # attempt 1 crashes mid-download, attempt 2 (same retry loop) succeeds
        result = run(conn, minio_client, batch, fake)
        assert result == "downloaded"
        assert len(calls) == 2
        assert canonical_row(conn, B_CRASH)["status"] == "downloaded"
        # crash must never leave a partial final object — only verified bytes
        assert _object_exists(minio_client, bronze_key(B_CRASH, md5(BODY)))
        assert _pending_keys(minio_client) == []


def test_grace_period_marks_permanently_missing_without_fetch(postgres, minio):
    minio_client = client(minio)
    make_bucket(minio_client)
    with psycopg.connect(postgres) as conn:
        batch = register(conn, B_GRACE, MD5_A)
        # age the row past the hard threshold: retry window exhausted (rule 12)
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE bronze_manifest SET created_ts = %s WHERE batch_ts = %s",
                (NOW - timedelta(days=8), B_GRACE),
            )
        batch = canonical_row(conn, B_GRACE)
        fake, calls = fetch_always(200)
        result = run(conn, minio_client, batch, fake)
        assert result == "permanently_missing"
        assert len(calls) == 0  # terminal: no fetch attempted
        assert canonical_row(conn, B_GRACE)["status"] == "permanently_missing"


def test_reprocess_required_batch_downloads(postgres, minio):
    minio_client = client(minio)
    make_bucket(minio_client)
    with psycopg.connect(postgres) as conn:
        register(conn, B_REPRO, MD5_A)
        record_replacement(conn, B_REPRO, md5(BODY))  # new md5 → reprocess
        batch = canonical_row(conn, B_REPRO)
        assert batch["status"] == "reprocess_required"
        fake, calls = fetch_always(200)
        result = run(conn, minio_client, batch, fake)
        assert result == "downloaded"
        assert len(calls) == 1
        assert canonical_row(conn, B_REPRO)["status"] == "downloaded"
        assert _object_exists(minio_client, bronze_key(B_REPRO, md5(BODY)))


def test_large_file_upload_stays_single_part_etag_is_md5(postgres, minio):
    """>5 MiB batch: upload must stay single-part so etag == source md5.

    minio-py default part_size (5 MiB) splits larger files into a multipart
    upload whose etag is md5-of-part-md5s-N — the downloader's etag check
    (which requires etag == source md5) would reject every real GDELT zip.
    """
    minio_client = client(minio)
    make_bucket(minio_client)
    with psycopg.connect(postgres) as conn:
        batch = register(conn, B_BIG, md5(BIG_BODY))
        fake, calls = fetch_always(200, body=BIG_BODY)
        result = run(conn, minio_client, batch, fake)
        assert result == "downloaded"
        assert len(calls) == 1
        stat = minio_client.stat_object(BUCKET, bronze_key(B_BIG, md5(BIG_BODY)))
        assert stat.etag == md5(BIG_BODY)
        assert canonical_row(conn, B_BIG)["status"] == "downloaded"
        assert _pending_keys(minio_client) == []


def _object_exists(minio_client, key):
    try:
        minio_client.stat_object(BUCKET, key)
        return True
    except Exception:
        return False


def _pending_keys(minio_client):
    return [
        obj.object_name
        for obj in minio_client.list_objects(BUCKET, prefix="_pending/", recursive=True)
    ]
