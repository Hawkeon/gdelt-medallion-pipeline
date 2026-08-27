"""Bronze ingest: fetch master list, download pending batches, update manifest.

Single SparkSession. Parallelism via Spark partitions, not Python threads.
"""
import argparse
import logging
import sys

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logger = logging.getLogger("ingest_bronze")

sys.path.insert(0, "/opt/spark")

from pyspark.sql import functions as F

from build.assets.bronze_assets import fetch_master_file_list, download_batch
from build.io.checkpoint import CheckpointManager
from build.io.manifest import ManifestStore
from build.utils.spark_session import get_spark_session
from build.utils.config import (
    MANIFEST_PATH, BRONZE_EVENTS_RAW_PATH, BRONZE_CHECKPOINT_PATH,
)


def _parse_ts_range(start_date: str | None, end_date: str | None, checkpoint_ts: int):
    if start_date:
        mn = int(start_date + "000000000")
        mx = int((end_date or start_date) + "235959000")
        return mn, mx, True
    if checkpoint_ts > 0:
        return checkpoint_ts, None, False
    return int("20260101000000000"), None, False


def run(spark, parallelism: int, start_date: str | None, end_date: str | None) -> None:
    logger.info("--- Bronze Ingest ---")
    chk = CheckpointManager(BRONZE_CHECKPOINT_PATH)
    min_ts, max_ts, is_backfill = _parse_ts_range(start_date, end_date, chk.get_last_checkpoint())
    logger.info("mode=%s min_ts=%s max_ts=%s", "backfill" if is_backfill else "incremental", min_ts, max_ts)

    fetch_master_file_list(spark, MANIFEST_PATH)

    manifest = ManifestStore(spark, MANIFEST_PATH)
    pending = manifest.get_pending_downloads(min_batch_ts=min_ts)
    if max_ts:
        pending = [r for r in pending if r["batch_ts"] <= max_ts]
    logger.info("pending=%d parallelism=%d", len(pending), parallelism)

    if not pending:
        return

    # Build DataFrame of pending batches, partition by batch_ts for parallelism.
    pdf = spark.createDataFrame([(r["batch_ts"],) for r in pending], ["batch_ts"]).repartition(parallelism, "batch_ts")
    batches = [r["batch_ts"] for r in pdf.collect()]

    ok, fail = 0, 0
    for batch_ts in batches:
        try:
            if download_batch(spark, batch_ts, MANIFEST_PATH, BRONZE_EVENTS_RAW_PATH):
                chk.update_checkpoint(batch_ts, force=is_backfill)
                ok += 1
            else:
                fail += 1
        except Exception as e:
            logger.error("batch %s failed: %s", batch_ts, e)
            fail += 1
        logger.info("bronze progress ok=%d fail=%d/%d", ok, fail, len(batches))

    from build.io.delta_io import DeltaIOManager
    try:
        DeltaIOManager(spark).optimize(MANIFEST_PATH)
    except Exception as e:
        logger.warning("manifest optimize failed: %s", e)

    logger.info("--- Bronze done: %d ok, %d fail ---", ok, fail)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--start-date", default=None)
    p.add_argument("--end-date", default=None)
    p.add_argument("--parallelism", type=int, default=4)
    args = p.parse_args()

    spark = get_spark_session("ingest_bronze")
    try:
        run(spark, args.parallelism, args.start_date, args.end_date)
    finally:
        spark.stop()
