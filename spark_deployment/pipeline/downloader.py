"""Download worker (task 1.4).

One batch = one HTTP GET with retry + backoff:
- 404 = slot not published yet -> stays 'new' (no retry; next cycle)
- 5xx/timeouts/network errors = transient -> retry up to max_retries
- 200 = stream to a local temp file, verify md5

Verified bytes are uploaded to MinIO `_pending/`, then a server-side copy
lands them at the content-addressed Bronze path and the pending object is
removed. A partial/corrupt upload can never appear at a final path.

Spec rule 4: status='downloaded' is committed only AFTER the verified
object exists in MinIO (stat_object as the gate).

Spec rule 12: a 'new' batch past the hard threshold becomes
'permanently_missing' without any fetch attempt.
"""
import asyncio
import hashlib
import logging
import os
import tempfile
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import aiohttp
from minio import Minio
from minio.commonconfig import CopySource

from pipeline.grace import classify_age
from pipeline.manifest import transition_status

logger = logging.getLogger(__name__)

CHUNK_BYTES = 64 * 1024
# S3 single-PUT cap (5 GiB). Upload with this part_size: minio-py only splits
# into a multipart upload when file size > part_size, and a multipart etag is
# md5-of-part-md5s-N — not the source md5. Every real GDELT zip is far below
# 5 GiB, so this keeps etag == md5 and the verification check meaningful.
SINGLE_PUT_PART_SIZE = 5 * 1024**3


@dataclass(frozen=True)
class DownloadConfig:
    bucket: str = "bronze"
    timeout_s: float = 60.0
    max_retries: int = 3
    retry_backoff_s: float = 5.0
    # Placeholders until spike 0.2b measures real GDELT publish behavior.
    publish_grace_s: int = 4 * 3600
    permanently_missing_s: int = 7 * 24 * 3600
    concurrency: int = 8


def classify_response(status: int) -> str:
    """HTTP status -> 'ok' | 'not_published' | 'transient'."""
    if status == 404:
        return "not_published"
    if status == 408 or status == 429 or status >= 500:
        return "transient"
    return "ok"


def verify_md5(path: str, expected: str) -> bool:
    """Stream-compare the file's md5 against the manifest value."""
    digest = hashlib.md5()
    try:
        with open(path, "rb") as f:
            for chunk in iter(lambda: f.read(CHUNK_BYTES), b""):
                digest.update(chunk)
    except OSError:
        return False
    return digest.hexdigest() == expected


def bronze_key(batch_ts: datetime, source_md5: str) -> str:
    """Content-addressed Bronze object path (spec Data And Contracts)."""
    fname = f"{batch_ts:%Y%m%d%H%M%S}.export.CSV.zip"
    return f"batch_ts={batch_ts:%Y%m%d%H%M%S}/{source_md5}/{fname}"


async def fetch_batch(session, url: str, dest_path: str, timeout_s: float) -> int:
    """Stream one batch to dest_path; returns HTTP status. Network errors raise."""
    timeout = aiohttp.ClientTimeout(total=timeout_s)
    async with session.get(url, timeout=timeout) as resp:
        if resp.status != 200:
            return resp.status
        with open(dest_path, "wb") as f:
            async for chunk in resp.content.iter_chunked(CHUNK_BYTES):
                f.write(chunk)
        return resp.status


async def process_batch(
    conn,
    client: Minio,
    config: DownloadConfig,
    batch: dict[str, Any],
    now: datetime,
    session=None,
    fetch=fetch_batch,
) -> str:
    """Advance one batch through download. Returns the outcome.

    Outcomes: 'downloaded' | 'pending' | 'failed' | 'permanently_missing' |
    'skipped'. Manifest status is only moved via transition_status — no
    out-of-band writes.
    """
    if batch["status"] not in ("new", "reprocess_required", "failed"):
        return "skipped"
    if batch["status"] == "failed":
        transition_status(conn, batch["batch_ts"], batch["source_md5"], "new")
        return await _download_with_retries(conn, client, config, batch, session, fetch)
    if batch["status"] == "new":
        age = (now - batch["created_ts"]).total_seconds()
        state = classify_age(age, config.publish_grace_s, config.permanently_missing_s)
        if state == "permanently_missing":
            transition_status(
                conn, batch["batch_ts"], batch["source_md5"], "permanently_missing"
            )
            return "permanently_missing"
    return await _download_with_retries(conn, client, config, batch, session, fetch)


async def _download_with_retries(
    conn, client, config, batch, session, fetch
) -> str:
    for attempt in range(1, config.max_retries + 1):
        try:
            result = await _attempt(conn, client, config, batch, session, fetch)
        except (aiohttp.ClientError, OSError, RuntimeError) as exc:
            logger.warning(
                "batch %s attempt %d/%d failed: %s",
                batch["batch_ts"],
                attempt,
                config.max_retries,
                exc,
            )
            result = "transient"
        if result == "downloaded":
            return "downloaded"
        if result == "not_published":
            return "pending"  # slot not there yet — next cycle
        if attempt < config.max_retries:
            await asyncio.sleep(config.retry_backoff_s)
    transition_status(conn, batch["batch_ts"], batch["source_md5"], "failed")
    return "failed"


async def _attempt(conn, client, config, batch, session, fetch) -> str:
    with tempfile.TemporaryDirectory(prefix="gdelt-dl-") as tmp:
        dest = os.path.join(tmp, "batch.zip")
        status = await fetch(session, batch["source_url"], dest, config.timeout_s)
        if status != 200:
            return classify_response(status)
        if not verify_md5(dest, batch["source_md5"]):
            logger.warning("md5 mismatch for batch %s", batch["batch_ts"])
            return "transient"
        _store_verified(client, config.bucket, batch, dest)
    # rule 4: only after the verified object exists in MinIO
    transition_status(conn, batch["batch_ts"], batch["source_md5"], "downloaded")
    return "downloaded"


def _store_verified(client, bucket, batch, local_path: str) -> None:
    """Upload verified bytes to _pending/, copy to the final path, clean up."""
    fname = f"{batch['batch_ts']:%Y%m%d%H%M%S}.export.CSV.zip"
    pending_key = f"_pending/{batch['source_md5']}/{fname}"
    result = client.fput_object(bucket, pending_key, local_path, part_size=SINGLE_PUT_PART_SIZE)
    if result.etag != batch["source_md5"]:
        client.remove_object(bucket, pending_key)
        raise RuntimeError(
            f"etag mismatch after upload for batch {batch['batch_ts']}"
        )
    final_key = bronze_key(batch["batch_ts"], batch["source_md5"])
    client.copy_object(bucket, final_key, CopySource(bucket, pending_key))
    client.remove_object(bucket, pending_key)
    client.stat_object(bucket, final_key)  # raises if absent — verification gate


async def run_worker(
    conn, client: Minio, config: DownloadConfig, batches: list[dict[str, Any]]
) -> dict[str, int]:
    """Download many batches with bounded concurrency (one chunk task)."""
    now = datetime.now().astimezone()
    semaphore = asyncio.Semaphore(config.concurrency)

    async def one(batch, session):
        async with semaphore:
            return await process_batch(conn, client, config, batch, now, session=session)

    async with aiohttp.ClientSession() as session:
        results = await asyncio.gather(*(one(b, session) for b in batches))
    return {outcome: results.count(outcome) for outcome in set(results)}
