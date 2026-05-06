from pyspark.sql import SparkSession
import os

DELTA_VERSION = os.getenv("DELTA_SPARK_VERSION", "3.2.0")


def get_spark_session(app_name: str = "GDETL_ETL") -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.jars.packages", f"io.delta:delta-spark_2.12:{DELTA_VERSION}")
    )
    return builder.getOrCreate()
