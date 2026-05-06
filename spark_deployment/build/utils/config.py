import os
from dotenv import load_dotenv

# Load .env file if present (does not override existing env vars)
load_dotenv()

# Base path for Spark inside the Docker container or local env
# Allows swapping local `/opt/spark/data` for `s3a://my-bucket/data`
DATA_BASE_PATH = os.getenv("GDELT_DATA_BASE_PATH", "/opt/spark/data")

# Checkpoints
BRONZE_CHECKPOINT_PATH = os.path.join(DATA_BASE_PATH, "checkpoint.json")
SILVER_CHECKPOINT_PATH = os.path.join(DATA_BASE_PATH, "silver_checkpoint.json")

# Bronze
MANIFEST_PATH = os.path.join(DATA_BASE_PATH, "bronze/gdelt/manifest")
BRONZE_EVENTS_RAW_PATH = os.path.join(DATA_BASE_PATH, "bronze/gdelt/events")
BRONZE_EVENTS_DELTA_PATH = os.path.join(DATA_BASE_PATH, "bronze/gdelt/events_delta")

# Silver
SILVER_EVENTS_DELTA_PATH = os.path.join(DATA_BASE_PATH, "silver/gdelt/events_delta")
QUARANTINE_PATH = os.path.join(DATA_BASE_PATH, "silver/gdelt/events_bad_records")

# Gold
GOLD_DW_PATH = os.path.join(DATA_BASE_PATH, "gold/dw")

# Parallelism
BRONZE_PARALLELISM = int(os.getenv("BRONZE_PARALLELISM", "4"))
SILVER_PARALLELISM = int(os.getenv("SILVER_PARALLELISM", "4"))

# Delta
DELTA_VACUUM_RETENTION_HOURS = int(os.getenv("DELTA_VACUUM_RETENTION_HOURS", "168"))
