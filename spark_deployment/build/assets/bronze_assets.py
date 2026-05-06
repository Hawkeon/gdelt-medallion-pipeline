from pyspark.sql import SparkSession
from ..io.local_fs import LocalFSIOManager
from ..io.manifest import ManifestStore
from ..utils.http import download_file, get_request_session
from ..utils.parsing import parse_batch_id_from_url
import logging
import os
import shutil

logger = logging.getLogger(__name__)

# Temp download directory — configurable via env var
TEMP_DOWNLOAD_BASE = os.getenv("GDELT_TEMP_DOWNLOAD_DIR", "/tmp/gdelt_download")

MASTER_FILE_LIST_URL = "http://data.gdeltproject.org/gdeltv2/masterfilelist.txt"
# For checking availability of specific batch
# http://data.gdeltproject.org/gdeltv2/20150218230000.export.CSV.zip

def fetch_master_file_list(spark: SparkSession, manifest_path: str):
    """
    Downloads masterfilelist.txt, parses it, and updates the manifest delta table.
    """
    logger.info("Fetching masterfilelist...")
    session = get_request_session()
    res = session.get(MASTER_FILE_LIST_URL)
    res.raise_for_status()
    
    # Parse lines
    lines = res.text.strip().split('\n')
    valid_entries = []
    
    for line in lines:
        parts = line.split()
        if len(parts) == 3:
            # size, hash, url
            file_size, file_hash, url = parts
            if "export.CSV.zip" in url:
                batch_ts = parse_batch_id_from_url(url)
                if batch_ts:
                    valid_entries.append((int(batch_ts), url, int(file_size), file_hash))
    
    logger.info(f"Found {len(valid_entries)} export entries.")
    
    # Update Manifest
    manifest = ManifestStore(spark, manifest_path)
    if valid_entries:
        df = spark.createDataFrame(valid_entries, ["batch_ts", "url", "file_size", "md5"])
        
        from pyspark.sql.functions import lit, current_timestamp
        import time
        import random
        
        source_df = df.withColumn("status", lit("new")).withColumn("downloaded_at", current_timestamp())
        
        max_retries = 5
        for attempt in range(max_retries):
            try:
                manifest.io.merge(
                    source_df=source_df,
                    target_path=manifest_path,
                    merge_condition="target.url = source.url",
                    insert_set={
                        "batch_ts": "source.batch_ts",
                        "url": "source.url",
                        "file_size": "source.file_size",
                        "md5": "source.md5",
                        "status": "source.status", # new
                        "downloaded_at": "source.downloaded_at" 
                    }
                )
                logger.info("Manifest updated successfully.")
                break # Success
            except Exception as e:
                if "ConcurrentAppendException" in str(e) and attempt < max_retries - 1:
                    sleep_time = random.uniform(2.0, 10.0)
                    logger.warning(f"Concurrent update detected in manifest. Retrying in {sleep_time:.2f}s... (Attempt {attempt+1}/{max_retries})")
                    time.sleep(sleep_time)
                else:
                    logger.error(f"Failed to update manifest: {e}")
                    raise e

def download_batch(spark: SparkSession, batch_ts: str, manifest_path: str, bronze_base_path: str):
    """
    Downloads a specific batch if status is 'new' or forced.
    Unzips and saves to bronze path.
    Updates manifest status.
    """
    manifest = ManifestStore(spark, manifest_path)
    
    # Find the URL for the batch
    # Reading manifest
    df = manifest.io.read(manifest_path).filter(f"batch_ts = {batch_ts}")
    rows = df.collect()
    if not rows:
        logger.warning(f"Batch {batch_ts} not found in manifest.")
        return
    
    row = rows[0]
    url = row['url']
    status = row['status']
    
    if status == 'downloaded':
        logger.info(f"Batch {batch_ts} already downloaded.")
        return

    logger.info(f"Downloading {url}...")
    
    # Create temp download path
    zip_name = url.split('/')[-1]
    temp_dir = f"{TEMP_DOWNLOAD_BASE}/{batch_ts}"
    os.makedirs(temp_dir, exist_ok=True)
    local_zip_path = os.path.join(temp_dir, zip_name)
    
    try:
        download_file(url, local_zip_path)
        
        # Unzip
        fs = LocalFSIOManager()
        extract_to = os.path.join(bronze_base_path, f"batch_ts={batch_ts}")
        
        # Ensure target dir exists and is clean?
        if os.path.exists(extract_to):
            shutil.rmtree(extract_to)
        os.makedirs(extract_to, exist_ok=True)
        
        fs.unzip(local_zip_path, extract_to)
        
        # Verify CSV exists
        files = os.listdir(extract_to)
        csv_file = next((f for f in files if f.endswith('.CSV')), None)
        if csv_file:
             logger.info(f"Successfully extracted {csv_file} to {extract_to}")
             manifest.update_status(url, "downloaded")
        else:
             logger.warning("No CSV found in zip.")
             # Update manifest?

    except Exception as e:
        logger.error(f"Error downloading {batch_ts}: {e}")
        # update status to 'failed'?
    finally:
        # Cleanup temp
        if os.path.exists(temp_dir):
            shutil.rmtree(temp_dir)
