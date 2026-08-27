"""Silver: read bronze CSV, parse, cast, dedupe, merge into Silver Delta.

Bad rows (wrong column count, malformed) are dropped with structured log.
Bronze layer is the audit trail; Silver is the typed, queryable surface.
"""
import logging

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, size, split, to_date, to_timestamp, trim, when
from pyspark.sql.types import StructType

from ..io.delta_io import DeltaIOManager
from ..io.manifest import ManifestStore
from ..schemas.gdelt_events import GDELT_EVENTS_V2_SCHEMA
from ..schemas.schema_detector import get_schema_for_batch

logger = logging.getLogger(__name__)


def silverize_batch(
    spark: SparkSession,
    batch_ts: int,
    bronze_base_path: str,
    silver_delta_path: str,
    manifest_path: str,
    schema: StructType | None = None,
) -> dict:
    """Silverize one batch. Returns dict with ok count, dropped count, schema name."""
    if schema is None:
        schema = get_schema_for_batch(f"{bronze_base_path}/batch_ts={batch_ts}", spark)

    input_path = f"{bronze_base_path}/batch_ts={batch_ts}"
    expected = len(schema.fields)

    raw = spark.read.text(input_path)
    split_col = split(col("value"), "\t")
    counted = raw.withColumn("n_fields", size(split_col))
    bad = counted.filter(col("n_fields") != expected)
    good = counted.filter(col("n_fields") == expected)

    bad_count = bad.count()
    if bad_count > 0:
        sample = bad.limit(3).collect()
        logger.warning(
            "dropped_rows batch_ts=%s expected_cols=%s dropped=%s sample=%s",
            batch_ts, expected, bad_count,
            [r["value"][:120] for r in sample],
        )

    if good.rdd.isEmpty():
        logger.warning("batch %s: 0 valid rows", batch_ts)
        return {"ok": 0, "dropped": bad_count, "schema": "v2"}

    parsed = good.select(*[split_col.getItem(i).alias(f.name) for i, f in enumerate(schema.fields)])

    cast_exprs = [
        when((trim(col(f.name)) == "NULL") | (trim(col(f.name)) == ""), None)
        .otherwise(col(f.name))
        .cast(f.dataType)
        .alias(f.name)
        for f in schema.fields
    ]
    silver_df = parsed.select(
        *cast_exprs,
        to_date(col("Day").cast("string"), "yyyyMMdd").alias("event_date"),
        to_timestamp(col("DATEADDED").cast("string"), "yyyyMMddHHmmss").alias("ingest_ts"),
    )

    io = DeltaIOManager(spark)
    io.merge(
        source_df=silver_df,
        target_path=silver_delta_path,
        merge_condition="target.GlobalEventID = source.GlobalEventID",
        update_set={c: f"source.{c}" for c in silver_df.columns},
        insert_set={c: f"source.{c}" for c in silver_df.columns},
    )

    manifest = ManifestStore(spark, manifest_path)
    rows = manifest.io.read(manifest_path).filter(f"batch_ts = {batch_ts}").collect()
    if rows:
        manifest.update_status(rows[0]["url"], "silverized")

    return {"ok": silver_df.count(), "dropped": bad_count, "schema": "v2"}
