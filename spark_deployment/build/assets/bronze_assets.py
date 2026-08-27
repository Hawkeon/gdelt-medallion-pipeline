"""Bronze: fetch masterfilelist, download pending batches, update manifest."""
import logging
import os
import shutil
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql.functions import lit, current_timestamp

from ..io.manifest import ManifestStore
from ..io.local_fs import LocalFSIOManager
from ..utils.http import download_file, get_request_session
from ..utils.parsing import parse_batch_id_from_url
from ..utils.config import MASTER_FILE_LIST_URL, GDELT_TEMP_DOWNLOAD_DIR

logger = logging.getLogger(__name__)


def fetch_master_file_list(spark: SparkSession, manifest_path: str) -> int:
    """Fetch masterfilelist.txt, upsert into manifest Delta table. Returns row count."""
    logger.info("Fetching masterfilelist...")
    session = get_request_session()
    res = session.get(MASTER_FILE_LIST_URL, timeout=30)
    res.raise_for_status()

    entries: list[tuple[int, str, int, str]] = []
    for line in res.text.strip().splitlines():
        parts = line.split()
        if len(parts) != 3:
            continue
        size_s, md5, url = parts
        if "export.CSV.zip" not in url:
            continue
        ts = parse_batch_id_from_url(url)
        if not ts:
            continue
        entries.append((int(ts), url, int(size_s), md5))

    logger.info("Found %d export entries.", len(entries))
    if not entries:
        return 0

    manifest = ManifestStore(spark, manifest_path)
    df = (
        spark.createDataFrame(entries, ["batch_ts", "url", "file_size", "md5"])
        .withColumn("status", lit("new"))
        .withColumn("downloaded_at", current_timestamp())
    )
    manifest.io.merge(
        source_df=df,
        target_path=manifest_path,
        merge_condition="target.url = source.url",
        update_set={
            "batch_ts": "source.batch_ts",
            "file_size": "source.file_size",
            "md5": "source.md5",
        },
        insert_set={
            "batch_ts": "source.batch_ts",
            "url": "source.url",
            "file_size": "source.file_size",
            "md5": "source.md5",
            "status": "source.status",
            "downloaded_at": "source.downloaded_at",
        },
    )
    return len(entries)


def download_batch(spark: SparkSession, batch_ts: int, manifest_path: str, bronze_base_path: str) -> bool:
    """Download one batch, unzip to bronze path, mark manifest 'downloaded'. Returns success."""
    manifest = ManifestStore(spark, manifest_path)
    rows = manifest.io.read(manifest_path).filter(f"batch_ts = {batch_ts}").collect()
    if not rows:
        logger.warning("Batch %s not in manifest.", batch_ts)
        return False

    row = rows[0]
    url = row["url"]
    if row["status"] == "downloaded":
        logger.info("Batch %s already downloaded.", batch_ts)
        return True

    zip_name = url.split("/")[-1]
    temp_dir = f"{GDELT_TEMP_DOWNLOAD_DIR}/{batch_ts}"
    local_zip = os.path.join(temp_dir, zip_name)
    os.makedirs(temp_dir, exist_ok=True)

    extract_to = os.path.join(bronze_base_path, f"batch_ts={batch_ts}")
    if os.path.exists(extract_to):
        shutil.rmtree(extract_to)
    os.makedirs(extract_to, exist_ok=True)

    try:
        download_file(url, local_zip)
        LocalFSIOManager().unzip(local_zip, extract_to)
        if any(f.endswith(".CSV") or f.endswith(".csv") for f in os.listdir(extract_to)):
            manifest.update_status(url, "downloaded")
            logger.info("Batch %s downloaded -> %s", batch_ts, extract_to)
            return True
        logger.warning("No CSV in zip for batch %s", batch_ts)
        return False
    except Exception as e:
        logger.error("Download failed for %s: %s", batch_ts, e)
        return False
    finally:
        if os.path.exists(temp_dir):
            shutil.rmtree(temp_dir)
