import sys
sys.path.insert(0, '/opt/spark')

from build.utils.spark_session import get_spark_session
from build.utils.config import MANIFEST_PATH

spark = get_spark_session("vaccum")

spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
spark.sql(f"VACUUM delta.`{MANIFEST_PATH}` RETAIN 0 HOURS")

spark.stop()