import sys 


sys.path.insert(0, '/opt/spark')

from pyspark.sql.functions import *
from build.utils.spark_session import get_spark_session
from build.io.delta_io import DeltaIOManager
from build.utils.config import MANIFEST_PATH

spark = get_spark_session("read_manifest")
manifest_path = MANIFEST_PATH
manifest_df = DeltaIOManager(spark).read(manifest_path)
manifest_df = manifest_df.withColumn("Date" , to_date(col("batch_ts"), "yyyyMMddHHmmss"))
manifest_df = manifest_df.filter((year(col('Date')) >= 2026)  & (col('status') != 'new')).orderBy(col('batch_ts').asc())
manifest_df = manifest_df.select(col('Date')).distinct() 
manifest_df.show()
spark.stop()