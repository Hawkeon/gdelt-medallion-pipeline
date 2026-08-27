from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, LongType, TimestampType
from pyspark.sql.functions import col, lit, current_timestamp
from .delta_io import DeltaIOManager
import os

class ManifestStore:
    def __init__(self, spark: SparkSession, path: str):
        self.spark = spark
        self.path = path
        self.io = DeltaIOManager(spark)
        self.schema = StructType([
            StructField("batch_ts", LongType(), True),
            StructField("url", StringType(), True),
            StructField("file_size", LongType(), True),
            StructField("md5", StringType(), True),
            StructField("status", StringType(), True), # 'downloaded', 'processed', 'failed'
            StructField("downloaded_at", TimestampType(), True)
        ])

    def _ensure_table(self):
        if not self.io.exists(self.path):
            self.spark.createDataFrame([], self.schema)\
                .write.format("delta").mode("ignore").save(self.path)

    def add_entry(self, batch_ts, url, file_size, md5, status='new'):
        self._ensure_table()
        rows = [(batch_ts, url, file_size, md5, status)]
        # Need to cast to match schema if strictly typed, but let's trust createDataFrame
        df = self.spark.createDataFrame(rows, schema=["batch_ts", "url", "file_size", "md5", "status"]) \
                 .withColumn("downloaded_at", current_timestamp())
        
        # Upsert based on batch_ts (assuming batch_ts is unique enough or use url)
        self.io.merge(
            source_df=df,
            target_path=self.path,
            merge_condition="target.url = source.url"
        )

    def update_status(self, url, status):
         self._ensure_table()
         delta_table = self.io.read(self.path) # or use DeltaTable directly
         # Use Delta Update
         from delta.tables import DeltaTable
         dt = DeltaTable.forPath(self.spark, self.path)
         dt.update(
             condition = col("url") == url,
             set = { "status": lit(status) }
         )

    def get_latest_batch(self):
        if not self.io.exists(self.path):
            return None
        return self.io.read(self.path).orderBy(col("batch_ts").desc()).limit(1)
        
    def get_pending_downloads(self, min_batch_ts: int = None):
        if not self.io.exists(self.path):
            return []
        
        df = self.io.read(self.path).filter(col("status") == "new")
        
        if min_batch_ts is not None:
             df = df.filter(col("batch_ts") >= min_batch_ts)
             
        # Return list of Row objects, sorted by time
        return df.orderBy("batch_ts").collect()

    def get_pending_silverization(self, min_batch_ts: int = None):
        if not self.io.exists(self.path):
            return []
        
        df = self.io.read(self.path).filter(col("status") == "downloaded")
        
        if min_batch_ts is not None:
             df = df.filter(col("batch_ts") >= min_batch_ts)
             
        return df.orderBy("batch_ts").collect()

    def is_downloaded(self, url):
        if not self.io.exists(self.path):
            return False
        return self.io.read(self.path).filter((col("url") == url) & (col("status") == "downloaded")).count() > 0
