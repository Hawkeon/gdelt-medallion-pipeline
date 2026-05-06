import sys
import logging

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s"
)
logger = logging.getLogger(__name__)

sys.path.insert(0, '/opt/spark')

from pyspark.sql.functions import *
from build.utils.spark_session import get_spark_session
from build.io.delta_io import DeltaIOManager
from build.utils.config import GOLD_DW_PATH

spark = get_spark_session("read_gold")
gold_path = GOLD_DW_PATH
gold_actor_dim = DeltaIOManager(spark).read(gold_path + "/dim_actor")
gold_fact_events = DeltaIOManager(spark).read(gold_path + "/fact_events")
gold_geo_dim = DeltaIOManager(spark).read(gold_path + "/dim_geography")


# The "Geopolitical Hotspot" Query using DataFrame API
hot_spot_df = gold_fact_events.join(
    gold_geo_dim, 
    gold_fact_events["ActionGeo_FeatureID"] == gold_geo_dim["Geo_FeatureID"],
    "inner"
).groupBy(
    gold_geo_dim["Geo_CountryCode"],
    gold_geo_dim["Geo_FullName"]
).agg(
    count(gold_fact_events["GlobalEventID"]).alias("Total_Events"),
    sum(gold_fact_events["NumMentions"]).alias("Total_Global_Mentions"),
    avg(gold_fact_events["GoldsteinScale"]).alias("Average_Impact_Scale")
).orderBy(
    col("Total_Global_Mentions").desc()
)

logger.info("--- Top 10 Geopolitical Hotspots by Media Mentions ---")
hot_spot_df.show(10, truncate=False)

spark.stop()