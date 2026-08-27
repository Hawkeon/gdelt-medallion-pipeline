"""Silver ingest: parse bronze CSVs, cast, drop bad rows, merge into Silver Delta."""
import argparse
import logging
import sys

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logger = logging.getLogger("ingest_silver")

sys.path.insert(0, "/opt/spark")

from build.assets.silver_assets import silverize_batch
from build.io.checkpoint import CheckpointManager
from build.io.manifest import ManifestStore
from build.io.delta_io import DeltaIOManager
from build.utils.spark_session import get_spark_session
from build.utils.config import (
    MANIFEST_PATH, BRONZE_EVENTS_RAW_PATH, SILVER_EVENTS_DELTA_PATH, SILVER_CHECKPOINT_PATH,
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
    logger.info("--- Silver Ingest ---")
    chk = CheckpointManager(SILVER_CHECKPOINT_PATH)
    min_ts, max_ts, is_backfill = _parse_ts_range(start_date, end_date, chk.get_last_checkpoint())
    logger.info("mode=%s min_ts=%s max_ts=%s", "backfill" if is_backfill else "incremental", min_ts, max_ts)

    manifest = ManifestStore(spark, MANIFEST_PATH)
    pending = manifest.get_pending_silverization(min_batch_ts=min_ts)
    if max_ts:
        pending = [r for r in pending if r["batch_ts"] <= max_ts]
    logger.info("pending=%d parallelism=%d", len(pending), parallelism)

    if not pending:
        return

    # Partition pending batches across N partitions for parallel processing.
    pdf = spark.createDataFrame([(r["batch_ts"],) for r in pending], ["batch_ts"]).repartition(parallelism, "batch_ts")
    batches = [r["batch_ts"] for r in pdf.collect()]

    total_ok, total_drop = 0, 0
    for batch_ts in batches:
        try:
            res = silverize_batch(spark, batch_ts, BRONZE_EVENTS_RAW_PATH, SILVER_EVENTS_DELTA_PATH, MANIFEST_PATH)
            total_ok += res["ok"]
            total_drop += res["dropped"]
            chk.update_checkpoint(batch_ts, force=is_backfill)
        except Exception as e:
            logger.error("silverize %s failed: %s", batch_ts, e)
        logger.info("silver progress ok=%d dropped=%d", total_ok, total_drop)

    io = DeltaIOManager(spark)
    for path in (MANIFEST_PATH, SILVER_EVENTS_DELTA_PATH):
        try:
            io.optimize(path)
        except Exception as e:
            logger.warning("optimize %s failed: %s", path, e)

    logger.info("--- Silver done: %d ok rows, %d dropped ---", total_ok, total_drop)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--start-date", default=None)
    p.add_argument("--end-date", default=None)
    p.add_argument("--parallelism", type=int, default=4)
    args = p.parse_args()

    spark = get_spark_session("ingest_silver")
    try:
        run(spark, args.parallelism, args.start_date, args.end_date)
    finally:
        spark.stop()
