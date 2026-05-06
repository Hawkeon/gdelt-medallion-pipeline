from build.utils.spark_session import get_spark_session
from build.io.delta_io import DeltaIOManager
from build.utils.config import BRONZE_EVENTS_DELTA_PATH
import logging

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s"
)
logger = logging.getLogger(__name__)

spark = get_spark_session("ReadDownstream")
io = DeltaIOManager(spark)
bronze_df = io.read(BRONZE_EVENTS_DELTA_PATH)

logger.info("Bronze Delta Table Contents:")
bronze_df.show(10, truncate=False)







