"""Delta VACUUM on all layer tables. Run weekly via Airflow or `make vacuum`."""
import logging
import sys

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logger = logging.getLogger("vacuum")

sys.path.insert(0, "/opt/spark")

from build.io.delta_io import DeltaIOManager
from build.utils.spark_session import get_spark_session
from build.utils.config import (
    MANIFEST_PATH, SILVER_EVENTS_DELTA_PATH, GOLD_DW_PATH, DELTA_VACUUM_RETENTION_HOURS,
)

TABLES = [MANIFEST_PATH, SILVER_EVENTS_DELTA_PATH, f"{GOLD_DW_PATH}/fact_events", f"{GOLD_DW_PATH}/dim_actor", f"{GOLD_DW_PATH}/dim_geography"]


if __name__ == "__main__":
    spark = get_spark_session("vacuum")
    io = DeltaIOManager(spark)
    for t in TABLES:
        try:
            logger.info("vacuum %s", t)
            io.vacuum(t, retention_hours=DELTA_VACUUM_RETENTION_HOURS)
        except Exception as e:
            logger.warning("vacuum %s failed: %s", t, e)
    spark.stop()
