"""Integration tests: downloaded-status invariant (task 1.7 DoD).

Spec rule 4, executable: status='downloaded' is committed only AFTER a
verified Bronze object exists. The checker flags forged statuses, lost
objects, and objects whose content no longer matches the manifest md5.
"""
import asyncio
import hashlib
from datetime import UTC, datetime

import psycopg
from minio import Minio
from pipeline.downloader import DownloadConfig, bronze_key, process_batch
from pipeline.invariants import check_downloaded_invariant
from pipeline.manifest import canonical_row, register_batch

ACCESS_KEY = "gdetl"
SECRET_KEY = "gdetlsecret"
BUCKET = "bronze"

# Distinct batch_ts per test: session-scoped fixtures persist across tests.
# Day 23 is unused by any other test file (checked 2026-08-28).
B_CLEAN = datetime(2026, 8, 23, 0, 0, tzinfo=UTC)
B_FORGE = datetime(2026, 8, 23, 0, 15, tzinfo=UTC)
B_LOST = datetime(2026, 8, 23, 0, 30, tzinfo=UTC)
B_TAMPER = datetime(2026, 8, 23, 0, 45, tzinfo=UTC)
NOW = datetime(2026, 8, 27, 12, 0, tzinfo=UTC)
URL = "http://gdelt/{ts}.export.CSV.zip"
BODY = b"invariant-test-zip-bytes"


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


def download(conn, minio_client, batch_ts, body=BODY):
    """Real process_batch path: verified upload, then downloaded status."""
    batch = register(conn, batch_ts, md5(body))
    asyncio.run(
        process_batch(conn, minio_client, _config(), batch, NOW, fetch=_ok_fetch(body))
    )


def _config():
    return DownloadConfig(bucket=BUCKET, max_retries=1, retry_backoff_s=0.0)


def _ok_fetch(body):
    async def _fetch(session, url, dest, timeout_s):
        from pathlib import Path

        Path(dest).write_bytes(body)
        return 200

    return _fetch


def test_clean_downloaded_state_has_no_violations(postgres, minio):
    minio_client = client(minio)
    make_bucket(minio_client)
    with psycopg.connect(postgres) as conn:
        download(conn, minio_client, B_CLEAN)
        assert canonical_row(conn, B_CLEAN)["status"] == "downloaded"
        violations = check_downloaded_invariant(conn, minio_client, BUCKET, B_CLEAN)
        assert violations == []


def test_forged_downloaded_status_without_object_detected(postgres, minio):
    """DoD: invariant fails when status is committed without a verified object."""
    minio_client = client(minio)
    make_bucket(minio_client)
    with psycopg.connect(postgres) as conn:
        register(conn, B_FORGE, md5(BODY))
        # Forge: bypass the transition matrix and downloader entirely.
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE bronze_manifest SET status = 'downloaded' "
                "WHERE batch_ts = %s",
                (B_FORGE,),
            )
        violations = check_downloaded_invariant(conn, minio_client, BUCKET, B_FORGE)
        assert len(violations) == 1
        assert violations[0]["reason"] == "object missing"


def test_object_lost_after_commit_detected(postgres, minio):
    minio_client = client(minio)
    make_bucket(minio_client)
    with psycopg.connect(postgres) as conn:
        download(conn, minio_client, B_LOST)
        minio_client.remove_object(BUCKET, bronze_key(B_LOST, md5(BODY)))
        violations = check_downloaded_invariant(conn, minio_client, BUCKET, B_LOST)
        assert len(violations) == 1
        assert violations[0]["reason"] == "object missing"


def test_object_content_tampered_after_commit_detected(postgres, minio):
    minio_client = client(minio)
    make_bucket(minio_client)
    with psycopg.connect(postgres) as conn:
        download(conn, minio_client, B_TAMPER)
        # Overwrite with different bytes: etag no longer matches source_md5.
        import io

        minio_client.put_object(
            BUCKET,
            bronze_key(B_TAMPER, md5(BODY)),
            io.BytesIO(b"tampered-bytes"),
            length=len(b"tampered-bytes"),
        )
        violations = check_downloaded_invariant(conn, minio_client, BUCKET, B_TAMPER)
        assert len(violations) == 1
        assert violations[0]["reason"] == "etag mismatch"
