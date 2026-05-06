from pyspark.sql import SparkSession
from pyspark.sql.functions import col, split, to_date, to_timestamp, lit, when, trim, size
from pyspark.sql.types import StructType
from ..io.delta_io import DeltaIOManager
from ..schemas.gdelt_events import GDELT_EVENTS_V2_SCHEMA
from ..quality.checks import validate_mandatory_fields
from ..quality.quarantine import QuarantineManager
from ..io.manifest import ManifestStore
import logging

logger = logging.getLogger(__name__)

DEFAULT_EXPECTED_COLS = 61


def silverize_batch(
    spark: SparkSession,
    batch_ts: str,
    bronze_base_path: str,
    silver_delta_path: str,
    quarantine_path: str,
    manifest_path: str,
    schema: StructType | None = None,
):
    """
    Reads bronze CSV for batch_ts.
    Cleans, validates, and merges into Silver Delta table.

    Args:
        spark: SparkSession
        batch_ts: Batch timestamp identifier
        bronze_base_path: Base path to bronze data
        silver_delta_path: Target Silver Delta table path
        quarantine_path: Path for quarantined bad records
        manifest_path: Path to manifest Delta table
        schema: Optional explicit schema to use. If None, auto-detects via schema_detector.
    """
    from ..schemas.schema_detector import get_schema_for_batch

    # Path construction
    input_path = f"{bronze_base_path}/batch_ts={batch_ts}"

    # Resolve schema: explicit takes precedence, else auto-detect
    if schema is None:
        schema = get_schema_for_batch(input_path, spark, explicit_schema=None)

    logger.info(f"Silverizing batch {batch_ts} from {input_path} with schema {schema.name if hasattr(schema, 'name') else 'v2'}...")

    manifest = ManifestStore(spark, manifest_path)
    rows = manifest.io.read(manifest_path).filter(f"batch_ts = {batch_ts}").collect()
    if not rows:
        logger.warning(f"Batch {batch_ts} not found in manifest for silverization.")
        return

    url = rows[0]['url']
    status = rows[0]['status']

    if status == 'silverized':
        logger.info(f"Batch {batch_ts} already silverized.")
        return

    # 1. Read Raw as Text to handle malformed rows safely
    raw_df = spark.read.text(input_path)

    # 2. Split and Check Column Count
    EXPECTED_COLS = len(schema.fields)
    split_col = split(col("value"), "\t")

    df_counted = raw_df.withColumn("n_fields", size(split_col))

    # 3. Separate Good vs Bad
    bad_rows = df_counted.filter(col("n_fields") != EXPECTED_COLS)
    good_rows = df_counted.filter(col("n_fields") == EXPECTED_COLS)

    # Handle Bad Rows
    bad_count = bad_rows.count()
    if bad_count > 0:
        logger.warning(f"Found {bad_count} bad rows (expected {EXPECTED_COLS} columns).")
        qm = QuarantineManager(spark, quarantine_path)
        bad_rows_with_reason = bad_rows.withColumn("reason", lit(f"Column count mismatch. Expected {EXPECTED_COLS}"))
        qm.quarantine_bad_records(bad_rows_with_reason, batch_ts=batch_ts)

    if good_rows.count() == 0:
        logger.warning("No valid rows to process.")
        return

    # 4. Parse Good Rows to Schema
    select_exprs = [split_col.getItem(i).alias(field.name) for i, field in enumerate(schema.fields)]
    parsed_df = good_rows.select(*select_exprs)

    # 5. Type Casting & Cleaning
    cast_exprs = []
    for field in schema.fields:
        c = field.name
        cleaned_col = when((trim(col(c)) == 'NULL') | (trim(col(c)) == ''), None).otherwise(col(c))
        cast_exprs.append(cleaned_col.cast(field.dataType).alias(c))

    # Apply all casting and derive new columns in a single projection
    silver_df = parsed_df.select(
        *cast_exprs,
        to_date(col("Day").cast("string"), "yyyyMMdd").alias("event_date"),
        to_timestamp(col("DATEADDED").cast("string"), "yyyyMMddHHmmss").alias("ingest_ts")
    )

    # 6. Merge into Silver
    io = DeltaIOManager(spark)

    logger.info("Merging into Silver Delta Table...")
    io.merge(
        source_df=silver_df,
        target_path=silver_delta_path,
        merge_condition="target.GlobalEventID = source.GlobalEventID",
        update_set={c: f"source.{c}" for c in silver_df.columns},
        insert_set={c: f"source.{c}" for c in silver_df.columns}
    )

    manifest.update_status(url, "silverized")
    logger.info(f"Batch {batch_ts} processed and silverized successfully.")
