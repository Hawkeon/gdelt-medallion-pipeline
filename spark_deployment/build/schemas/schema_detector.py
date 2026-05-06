"""
Schema version registry and detector for GDELT event data.

GDELT schema can evolve between versions. This module provides:
- A registry of known schema versions by column count
- A detector that reads the CSV header to determine the schema version
- Fallback to the most recent stable schema when unknown versions are encountered
"""
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType
import logging

logger = logging.getLogger(__name__)

# Schema version registry: column_count -> (version_name, schema)
_SCHEMA_REGISTRY: dict[int, tuple[str, StructType]] = {}


def _register_schema(version_name: str, schema: StructType):
    _SCHEMA_REGISTRY[len(schema.fields)] = (version_name, schema)


def detect_schema_version(bronze_path: str, spark: SparkSession) -> tuple[str, StructType]:
    """
    Reads the first line of a bronze CSV to detect the column count
    and returns the matching schema version.

    Falls back to GDELT_EVENTS_V2_SCHEMA (61 cols) if unknown count.

    Returns:
        tuple of (version_name, schema)
    """
    from .gdelt_events import GDELT_EVENTS_V2_SCHEMA

    # Register known schemas by column count
    _register_schema("v2_61cols", GDELT_EVENTS_V2_SCHEMA)

    try:
        # Read first line of any CSV in the batch directory as text
        import os
        csv_files = [
            f for f in os.listdir(bronze_path)
            if f.endswith(".CSV") or f.endswith(".csv")
        ]
        if not csv_files:
            logger.warning(f"No CSV file found in {bronze_path}, defaulting to v2_61cols")
            return "v2_61cols", GDELT_EVENTS_V2_SCHEMA

        sample_path = f"{bronze_path}/{csv_files[0]}"
        header_line = spark.read.text(sample_path, lineSep="\n").limit(1).collect()

        if not header_line:
            logger.warning(f"Could not read header from {sample_path}, defaulting to v2_61cols")
            return "v2_61cols", GDELT_EVENTS_V2_SCHEMA

        # First line is the header (tab-separated column names or empty for GDELT)
        # GDELT CSV has no header line — the first data row IS the first event.
        # Instead, count tabs in the first data row to determine column count.
        first_row = header_line[0]["value"]
        col_count = first_row.count("\t") + 1

        version_name, schema = _SCHEMA_REGISTRY.get(
            col_count,
            (None, None)
        )

        if version_name is None:
            logger.warning(
                f"Unknown schema with {col_count} columns detected. "
                f"Expected one of {list(_SCHEMA_REGISTRY.keys())}. "
                f"Falling back to v2_61cols."
            )
            return "v2_61cols", GDELT_EVENTS_V2_SCHEMA

        logger.info(f"Detected schema version: {version_name} ({col_count} columns)")
        return version_name, schema

    except Exception as e:
        logger.warning(f"Schema detection failed: {e}. Defaulting to v2_61cols.")
        return "v2_61cols", GDELT_EVENTS_V2_SCHEMA


def get_schema_for_batch(
    bronze_path: str,
    spark: SparkSession,
    explicit_schema: StructType | None = None
) -> StructType:
    """
    Returns the schema to use for silverizing a batch.

    If explicit_schema is provided (e.g. from CLI flag), use it.
    Otherwise auto-detect from the bronze CSV header.
    """
    if explicit_schema is not None:
        logger.info("Using explicitly provided schema")
        return explicit_schema

    _, schema = detect_schema_version(bronze_path, spark)
    return schema
