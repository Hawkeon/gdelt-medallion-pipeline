"""Spike 0.1b (Spark engine): Silver MERGE vs APPEND cost on copies of the real silver table.

This is the REAL current engine path: Spark + delta-spark, same merge semantics as
``build/io/delta_io.py DeltaIOManager.merge`` (update_set/insert_set = all columns,
predicate ``target.GlobalEventID = source.GlobalEventID``).

Cases:
  replay — 10k rows from the silver table itself (~100% overlap, update path)
  fresh  — real bronze batch 20260128064500 (0% overlap, insert path)

Usage:
    python3 bench_merge_append_spark.py [--reps N] [--work-dir DIR] [--results-dir DIR]
"""
import argparse
import glob
import json
import logging
import os
import shutil
import sys
import time

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logger = logging.getLogger("bench_merge_append_spark")

import pyspark.sql.functions as F  # noqa: E402 — imported after logging setup for bench clarity

DEFAULT_REPO = "/run/media/hawkeon/New Volume/code/GDETL/spark_deployment/data"
PREDICATE = "target.GlobalEventID = source.GlobalEventID"


def _delta_log_bytes(table_path: str) -> int:
    log_dir = os.path.join(table_path, "_delta_log")
    return sum(os.path.getsize(os.path.join(log_dir, f))
               for f in os.listdir(log_dir) if os.path.isfile(os.path.join(log_dir, f)))


def _parquet_count(table_path: str) -> int:
    return len(glob.glob(os.path.join(table_path, "*.parquet")))


def ensure_bronze_aligned(silver_names: list[str], bronze_parquet: str, out_path: str) -> str:
    """Generate silver-schema-aligned parquet from the raw bronze batch (duckdb).

    Recomputes event_date/ingest_ts the way silverize does; casts happen on the
    Spark side after read. Needed because the raw bronze parquet (61 cols) cannot
    be appended to the 63-col silver table as-is.
    """
    if os.path.exists(out_path):
        return out_path
    import duckdb
    con = duckdb.connect()
    bronze_names = [r[0] for r in con.execute(
        f"DESCRIBE SELECT * FROM read_parquet('{bronze_parquet}')").fetchall()]
    exprs = []
    for c in silver_names:
        if c in bronze_names:
            exprs.append(f'"{c}"')
        elif c == "event_date":
            exprs.append('CAST(strptime(cast("Day" as varchar), \'%Y%m%d\') AS DATE) AS event_date')
        elif c == "ingest_ts":
            exprs.append('strptime(cast("DATEADDED" as varchar), \'%Y%m%d%H%M%S\') AS ingest_ts')
        else:
            exprs.append(f'NULL AS "{c}"')
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    con.execute(f"COPY (SELECT {', '.join(exprs)} FROM read_parquet('{bronze_parquet}')) "
                f"TO '{out_path}' (FORMAT PARQUET)")
    con.close()
    return out_path


def get_spark():
    from delta.pip_utils import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession
    builder = (
        SparkSession.builder
        .master("local[4]")
        .appName("spike01_merge_append")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )
    configure_spark_with_delta_pip(builder)
    return builder.getOrCreate()


def bench_op(spark, table_path: str, incoming, op: str) -> dict[str, object]:
    before = {"files": _parquet_count(table_path), "log_bytes": _delta_log_bytes(table_path)}
    t0 = time.perf_counter()
    if op == "append":
        incoming.write.format("delta").mode("append").save(table_path)
    else:
        from delta.tables import DeltaTable
        cols = [c for c in incoming.columns]
        (DeltaTable.forPath(spark, table_path).alias("target")
         .merge(incoming.alias("source"), PREDICATE)
         .whenMatchedUpdate(set={c: f"source.{c}" for c in cols})
         .whenNotMatchedInsert(values={c: f"source.{c}" for c in cols})
         .execute())
    seconds = time.perf_counter() - t0
    after = {"files": _parquet_count(table_path), "log_bytes": _delta_log_bytes(table_path)}
    return {
        "op": op,
        "seconds": round(seconds, 3),
        "files_delta": after["files"] - before["files"],
        "log_bytes_delta": after["log_bytes"] - before["log_bytes"],
    }


def bench_case(spark, case: str, incoming, reps: int, work_dir: str,
               silver_table: str) -> list[dict[str, object]]:
    results: list[dict] = []
    rows_in = incoming.count()
    for rep in range(1, reps + 1):
        pair = {}
        for mode in ("append", "merge"):
            table_dir = os.path.join(work_dir, f"{case}_{mode}_r{rep}")
            shutil.rmtree(table_dir, ignore_errors=True)
            shutil.copytree(silver_table, table_dir)
            pair[mode] = bench_op(spark, table_dir, incoming, mode)
            logger.info("case=%s rep=%d %s=%.3fs", case, rep, mode, pair[mode]["seconds"])
        results.append({"case": case, "rep": rep, "rows_in": rows_in,
                        "append": pair["append"], "merge": pair["merge"]})
    return results


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--reps", type=int, default=3)
    p.add_argument("--work-dir", default="/tmp/gdelt_spike_bench_spark")
    p.add_argument("--results-dir", default=None)
    p.add_argument("--repo", default=DEFAULT_REPO,
                   help="spark_deployment/data dir (default: author machine path)")
    args = p.parse_args()
    os.makedirs(args.work_dir, exist_ok=True)
    silver_table = os.path.join(args.repo, "silver/gdelt/events_delta")
    bronze_batch = os.path.join(args.repo, "GDETL/20260128064500.export.CSV.parquet")

    spark = get_spark()
    try:
        silver = spark.read.format("delta").load(silver_table).cache()
        n = silver.count()
        logger.info("silver table: %d rows", n)
        replay = silver.limit(10_000)
        bronze_aligned = ensure_bronze_aligned(
            silver.schema.fieldNames(), bronze_batch,
            os.path.join(args.work_dir, "bronze_aligned.parquet"))
        fresh = spark.read.parquet(bronze_aligned)
        if fresh.schema != silver.schema:
            # align types to the delta table schema (parquet round-trip changed some types)
            fresh = fresh.select(
                *[F.col(c).cast(silver.schema[c].dataType).alias(c) for c in silver.schema.fieldNames()])

        all_results = {
            "silver_rows": n,
            "engine": f"Spark {spark.version} + delta-spark (local[4], 4g driver)",
            "cases": {},
        }
        for case, incoming in (("replay_10k_overlap", replay), ("fresh_bronze_batch", fresh)):
            all_results["cases"][case] = bench_case(
                spark, case, incoming, args.reps, args.work_dir, silver_table)

        out_json = os.path.join(args.results_dir or ".", "merge_append_results_spark.json")
        os.makedirs(os.path.dirname(out_json) or ".", exist_ok=True)
        with open(out_json, "w") as f:
            json.dump(all_results, f, indent=2)
        for case, rows in all_results["cases"].items():
            for mode in ("append", "merge"):
                secs = sorted(r[mode]["seconds"] for r in rows)
                print(f"{case:24s} {mode:7s} median={secs[len(secs)//2]:.3f}s "
                      f"min={secs[0]:.3f}s max={secs[-1]:.3f}s")
        logger.info("results written to %s", out_json)
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
