import sys
import os
import logging

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s"
)
logger = logging.getLogger(__name__)

sys.path.append(os.path.join(os.path.dirname(__file__), '..'))

from build.utils.spark_session import get_spark_session
from build.io.manifest import ManifestStore
from build.utils.config import MANIFEST_PATH

if __name__ == "__main__":
    spark = get_spark_session("ResetManifest")
    
    logger.info(f"Resetting Manifest at {MANIFEST_PATH}")
    
    # 1. Force Delete
    try:
        if os.path.exists(MANIFEST_PATH): # This checks container path
             import shutil
             shutil.rmtree(MANIFEST_PATH)
             logger.info("Deleted path via python shutil.")
        
        # Also use Hadoop FS to be sure
        fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(spark._jsc.hadoopConfiguration())
        path = spark._jvm.org.apache.hadoop.fs.Path(MANIFEST_PATH)
        if fs.exists(path):
            fs.delete(path, True)
            logger.info("Deleted path via Hadoop FS.")
    except Exception as e:
        logger.warning(f"Deletion warning: {e}")

    # 2. Recreate
    store = ManifestStore(spark, MANIFEST_PATH)
    store._ensure_table()

    # 3. Verify
    logger.info("Verifying schema...")
    df = spark.read.format("delta").load(MANIFEST_PATH)
    df.printSchema()
    
    logger.info("DONE. Manifest table reset.")
    spark.stop()
