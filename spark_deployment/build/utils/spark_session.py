"""Build a SparkSession. Connects to cluster via SPARK_MASTER env (default spark://spark-master:7077)."""
import os
from pyspark.sql import SparkSession

DELTA_VERSION = os.getenv("DELTA_SPARK_VERSION", "3.2.0")
SPARK_MASTER = os.getenv("SPARK_MASTER", "spark://spark-master:7077")


def get_spark_session(app_name: str = "GDETL_ETL") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .master(os.getenv("SPARK_MASTER", SPARK_MASTER))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.jars.packages", f"io.delta:delta-spark_2.12:{DELTA_VERSION}")
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "4g"))
        .config("spark.executor.memory", os.getenv("SPARK_EXECUTOR_MEMORY", "4g"))
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SQL_SHUFFLE_PARTITIONS", "32"))
        .getOrCreate()
    )
