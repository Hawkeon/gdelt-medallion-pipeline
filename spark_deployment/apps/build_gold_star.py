import sys
import os
import argparse
import logging

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s"
)
logger = logging.getLogger(__name__)

sys.path.insert(0, '/opt/spark')

from build.io.checkpoint import CheckpointManager
from build.assets.gold_assets import build_star_schema
from build.utils.spark_session import get_spark_session
from build.utils.config import MANIFEST_PATH, SILVER_EVENTS_DELTA_PATH, GOLD_DW_PATH, SILVER_CHECKPOINT_PATH


def _parse_ts_range(start_date: str | None, end_date: str | None, checkpoint_ts: int):
    """Convert YYYYMMDD date strings to batch_ts range."""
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
    return int("20260101000000000"), None, False


def run_gold_transform(
    spark,
    silver_delta_path: str,
    gold_dw_path: str,
    checkpoint_path: str,
    start_date: str | None = None,
    end_date: str | None = None,
):
    logger.info("--- Starting Gold Transform ---")
    checkpoint_mgr = CheckpointManager(checkpoint_path)

    min_ts, max_ts, is_backfill = _parse_ts_range(
        start_date, end_date, checkpoint_mgr.get_last_checkpoint()
    )

    if is_backfill:
        logger.info(f"Mode: Backfill from {start_date} to {end_date or start_date} (TS: {min_ts} - {max_ts})")
    else:
        logger.info(f"Mode: Incremental from checkpoint (TS: {min_ts})")

    build_star_schema(spark, silver_delta_path, gold_dw_path, min_ts)

    # Update checkpoint
    from build.io.delta_io import DeltaIOManager
    io = DeltaIOManager(spark)
    if io.exists(silver_delta_path):
        query = f"SELECT MAX(batch_ts) AS max_ts FROM delta.`{silver_delta_path}`"
        if max_ts:
            query += f" WHERE batch_ts <= {max_ts}"
        max_ts_df = spark.sql(query)
        max_ts_row = max_ts_df.collect()
        if max_ts_row and max_ts_row[0]["max_ts"]:
            checkpoint_mgr.update_checkpoint(max_ts_row[0]["max_ts"], force=is_backfill)
            logger.info(f"Checkpoint updated to {max_ts_row[0]['max_ts']}")

    logger.info("--- Gold Transform Complete ---")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Gold layer transform for GDELT data pipeline")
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
    args = parser.parse_args()

    spark = get_spark_session("BuildGoldLayer")
    try:
        run_gold_transform(
            spark,
            SILVER_EVENTS_DELTA_PATH,
            GOLD_DW_PATH,
            SILVER_CHECKPOINT_PATH,
            start_date=args.start_date,
            end_date=args.end_date,
        )
    finally:
        spark.stop()
