"""Path config for GDELT pipeline."""
import os
from dotenv import load_dotenv

load_dotenv()

DATA_BASE_PATH = os.getenv("GDELT_DATA_BASE_PATH", "/opt/spark/data")

# Checkpoints
BRONZE_CHECKPOINT_PATH = os.path.join(DATA_BASE_PATH, "bronze/checkpoint.json")
SILVER_CHECKPOINT_PATH = os.path.join(DATA_BASE_PATH, "silver/checkpoint.json")
GOLD_CHECKPOINT_PATH = os.path.join(DATA_BASE_PATH, "gold/checkpoint.json")

# Bronze
MANIFEST_PATH = os.path.join(DATA_BASE_PATH, "bronze/manifest")
BRONZE_EVENTS_RAW_PATH = os.path.join(DATA_BASE_PATH, "bronze/events")

# Silver
SILVER_EVENTS_DELTA_PATH = os.path.join(DATA_BASE_PATH, "silver/events")

# Gold
GOLD_DW_PATH = os.path.join(DATA_BASE_PATH, "gold/dw")

# Spark
SPARK_MASTER = os.getenv("SPARK_MASTER", "spark://spark-master:7077")
SPARK_SHUFFLE_PARTITIONS = int(os.getenv("SPARK_SQL_SHUFFLE_PARTITIONS", "32"))
SPARK_DRIVER_MEMORY = os.getenv("SPARK_DRIVER_MEMORY", "4g")
SPARK_EXECUTOR_MEMORY = os.getenv("SPARK_EXECUTOR_MEMORY", "4g")

# Delta
DELTA_VACUUM_RETENTION_HOURS = int(os.getenv("DELTA_VACUUM_RETENTION_HOURS", "168"))

# GDELT source
MASTER_FILE_LIST_URL = "http://data.gdeltproject.org/gdeltv2/masterfilelist.txt"
GDELT_TEMP_DOWNLOAD_DIR = os.getenv("GDELT_TEMP_DOWNLOAD_DIR", "/tmp/gdelt_download")
