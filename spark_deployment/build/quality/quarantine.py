from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, lit, md5, concat_ws
from ..io.delta_io import DeltaIOManager


class QuarantineManager:
    """
    Manages a quarantine Delta table for bad/malformed records.
    Uses batch_ts + content hash as merge key so re-running a batch is idempotent.
    """

    def __init__(self, spark: SparkSession, quarantine_path: str):
        self.spark = spark
        self.io = DeltaIOManager(spark)
        self.quarantine_path = quarantine_path

    def quarantine_bad_records(self, df: DataFrame, reason_col: str = "reason", batch_ts: str | None = None):
        """
        Writes bad records to quarantine table with deduplication.
        batch_ts + md5(value) is the merge key — re-running same batch won't duplicate records.
        """
        if batch_ts:
            df = df.withColumn("batch_ts", lit(batch_ts))

        # Content hash for deduplication
        df = df.withColumn(
            "_row_hash",
            md5(concat_ws("||", col("value"), col("n_fields").cast("string")))
        )

        # Initial write if table doesn't exist
        if not self.io.exists(self.quarantine_path):
            self.io.write(df.drop("_row_hash"), self.quarantine_path, mode="overwrite")
            return

        # Merge: only insert new rows (skip existing hash+batch_ts combos)
        self.io.merge(
            source_df=df,
            target_path=self.quarantine_path,
            merge_condition="target._row_hash = source._row_hash AND target.batch_ts = source.batch_ts",
            update_set=None,
            insert_set={c: f"source.{c}" for c in df.columns if c != "_row_hash"},
        )
