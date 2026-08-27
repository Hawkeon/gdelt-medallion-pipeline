"""Gold transform: build star schema from Silver. Idempotent merges on surrogate keys."""
import argparse
import logging
import sys

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logger = logging.getLogger("build_gold")

sys.path.insert(0, "/opt/spark")

from build.assets.gold_assets import build_star_schema
from build.io.checkpoint import CheckpointManager
from build.io.delta_io import DeltaIOManager
from build.utils.spark_session import get_spark_session
from build.utils.config import SILVER_EVENTS_DELTA_PATH, GOLD_DW_PATH, SILVER_CHECKPOINT_PATH


def _parse_ts_range(start_date: str | None, end_date: str | None, checkpoint_ts: int):
    if start_date:
        mn = int(start_date + "000000000")
        mx = int((end_date or start_date) + "235959000")
        return mn, mx, True
    if checkpoint_ts > 0:
        return checkpoint_ts, None, False
    return int("20260101000000000"), None, False


def run(spark, start_date: str | None, end_date: str | None) -> None:
    logger.info("--- Gold Transform ---")
    chk = CheckpointManager(SILVER_CHECKPOINT_PATH)
    min_ts, max_ts, is_backfill = _parse_ts_range(start_date, end_date, chk.get_last_checkpoint())
    logger.info("mode=%s min_ts=%s max_ts=%s", "backfill" if is_backfill else "incremental", min_ts, max_ts)

    build_star_schema(spark, SILVER_EVENTS_DELTA_PATH, GOLD_DW_PATH, min_ts)

    io = DeltaIOManager(spark)
    if io.exists(SILVER_EVENTS_DELTA_PATH):
        q = f"SELECT MAX(batch_ts) AS m FROM delta.`{SILVER_EVENTS_DELTA_PATH}`"
        if max_ts:
            q += f" WHERE batch_ts <= {max_ts}"
        rows = spark.sql(q).collect()
        if rows and rows[0]["m"]:
            chk.update_checkpoint(int(rows[0]["m"]), force=is_backfill)
    logger.info("--- Gold done ---")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--start-date", default=None)
    p.add_argument("--end-date", default=None)
    args = p.parse_args()

    spark = get_spark_session("build_gold")
    try:
        run(spark, args.start_date, args.end_date)
    finally:
        spark.stop()
