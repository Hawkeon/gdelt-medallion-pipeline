import sys
import os
import argparse
import logging
from datetime import datetime, timedelta

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s"
)
logger = logging.getLogger(__name__)

sys.path.insert(0, '/opt/spark')

from build.io.checkpoint import CheckpointManager
from build.assets.bronze_assets import fetch_master_file_list, download_batch
from build.io.manifest import ManifestStore
from build.utils.spark_session import get_spark_session
from build.io.delta_io import DeltaIOManager
from build.utils.config import MANIFEST_PATH, BRONZE_EVENTS_RAW_PATH, BRONZE_CHECKPOINT_PATH, BRONZE_EVENTS_DELTA_PATH
from concurrent.futures import ThreadPoolExecutor, as_completed
import threading

# Thread-local storage for Spark session per thread
_thread_local = threading.local()


def _download_single_batch(args):
    """Download and process a single batch. Runs in thread pool."""
    batch_ts, manifest_path, bronze_base_path = args

    if not hasattr(_thread_local, 'spark') or _thread_local.spark is None:
        _thread_local.spark = get_spark_session(f"bronze_download_{batch_ts}")

    try:
        download_batch(
            spark=_thread_local.spark,
            batch_ts=batch_ts,
            manifest_path=manifest_path,
            bronze_base_path=bronze_base_path
        )
        return batch_ts, None
    except Exception as e:
        return batch_ts, str(e)
    finally:
        if hasattr(_thread_local, 'spark') and _thread_local.spark:
            _thread_local.spark.stop()
            _thread_local.spark = None


def _parse_ts_range(start_date: str | None, end_date: str | None, checkpoint_ts: int):
    """
    Convert YYYYMMDD date strings to batch_ts range.
    Returns (min_batch_ts, max_batch_ts, is_backfill).
    """
    if start_date and end_date:
        min_ts = int(start_date + "000000000")
        max_ts = int(end_date + "235959000")
        return min_ts, max_ts, True
    if start_date:
        min_ts = int(start_date + "000000000")
        max_ts = int(start_date + "235959000")
        return min_ts, max_ts, True
    if checkpoint_ts > 0:
        return checkpoint_ts, None, False
    # Default to 2026 start
    return int("20260101000000000"), None, False


def run_manual_ingest(
    spark,
    manifest_path: str,
    bronze_path: str,
    checkpoint_path: str,
    bronze_delta_path: str,
    start_date: str | None = None,
    end_date: str | None = None,
    parallelism: int = 4,
):
    logger.info("--- Starting Bronze Ingestion ---")
    io = DeltaIOManager(spark)
    checkpoint_mgr = CheckpointManager(checkpoint_path)

    min_ts, max_ts, is_backfill = _parse_ts_range(
        start_date, end_date, checkpoint_mgr.get_last_checkpoint()
    )

    if is_backfill:
        logger.info(f"Mode: Backfill from {start_date} to {end_date or start_date} (TS: {min_ts} - {max_ts})")
    else:
        logger.info(f"Mode: Incremental from checkpoint (TS: {min_ts})")

    # Discovery
    fetch_master_file_list(spark, manifest_path)

    # Identify pending downloads in range
    manifest = ManifestStore(spark, manifest_path)
    pending_batches = manifest.get_pending_downloads(min_batch_ts=min_ts)

    if max_ts:
        pending_batches = [r for r in pending_batches if r["batch_ts"] <= max_ts]

    logger.info(f"Found {len(pending_batches)} batches to process.")
    logger.info(f"Parallelism: {parallelism}")

    if not pending_batches:
        logger.info("No batches to process.")
        return

    # Process in parallel
    batch_args = [
        (row['batch_ts'], manifest_path, bronze_path)
        for row in pending_batches
    ]

    completed = []
    failed = []

    with ThreadPoolExecutor(max_workers=parallelism) as executor:
        futures = {
            executor.submit(_download_single_batch, args): args[0]
            for args in batch_args
        }

        for future in as_completed(futures):
            batch_ts, error = future.result()
            if error is None:
                checkpoint_mgr.update_checkpoint(batch_ts, force=is_backfill)
                completed.append(batch_ts)
                logger.info(f"OK: {batch_ts} ({len(completed)}/{len(pending_batches)})")
            else:
                failed.append((batch_ts, error))
                logger.error(f"FAIL: {batch_ts} - {error}")

    # Optimize
    logger.info("--- Running Delta Optimize ---")
    try:
        logger.info("Optimizing Manifest Table...")
        io.optimize(manifest_path)
    except Exception as e:
        logger.warning(f"Bronze Optimization failed: {e}")

    logger.info(f"--- Ingestion Complete: {len(completed)} OK, {len(failed)} failed ---")
    if failed:
        logger.warning("Failed batches: %s", [b for b, _ in failed])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Bronze ingestion for GDELT data pipeline")
    parser.add_argument(
        "--start-date",
        type=str,
        default=None,
        help="Backfill start date in YYYYMMDD format (e.g. 20260101). "
             "If not set, resumes from checkpoint.",
    )
    parser.add_argument(
        "--end-date",
        type=str,
        default=None,
        help="Backfill end date in YYYYMMDD format (e.g. 20260131). "
             "Defaults to start-date if not set.",
    )
    parser.add_argument(
        "--parallelism",
        type=int,
        default=4,
        help="Number of concurrent download threads.",
    )
    args = parser.parse_args()

    spark = get_spark_session("ingest_bronze")
    try:
        run_manual_ingest(
            spark,
            MANIFEST_PATH,
            BRONZE_EVENTS_RAW_PATH,
            BRONZE_CHECKPOINT_PATH,
            BRONZE_EVENTS_DELTA_PATH,
            start_date=args.start_date,
            end_date=args.end_date,
            parallelism=args.parallelism,
        )
    finally:
        spark.stop()
