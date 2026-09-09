"""Analyst read path (task 4.1): DuckDB sample queries over the Silver and
Gold Parquet trees.

The trees are MinIO prefixes mirrored to local disk preserving the hive
layout (event_date=X in the path — duckdb recovers the partition column
with hive_partitioning=true). Queries target the exact column names the
writers emit (silver: GDELT raw names + lineage; gold: star-schema dims
+ fact_events).

Mirroring:
    mc mirror bronze/silver/events/ ./silver/    (or duckdb httpfs for
    mc mirror bronze/gold/       ./gold/          direct s3 reads)
"""
import logging
from pathlib import Path

logger = logging.getLogger(__name__)


def _silver_glob(silver_dir: Path) -> str:
    return str(silver_dir / "**" / "*.parquet")


def silver_daily_counts(silver_dir: Path) -> list[tuple[str, int]]:
    """Rows ingested per event_date across all Silver batches."""
    import duckdb

    rows = duckdb.sql(
        "SELECT CAST(event_date AS VARCHAR) AS day, count(*) AS n "
        "FROM read_parquet(?, hive_partitioning = true, union_by_name = true) "
        "GROUP BY CAST(event_date AS VARCHAR) ORDER BY day",
        params=[_silver_glob(silver_dir)],
    ).fetchall()
    return [(day, int(n)) for day, n in rows]


def gold_top_actors(gold_dir: Path, limit: int = 5) -> list[tuple[str, int]]:
    """Most-frequently-reported actors (actor1 role) by event count."""
    import duckdb

    rows = duckdb.sql(
        "SELECT da.actor_name, count(*) AS events "
        "FROM read_parquet(?, hive_partitioning = true, union_by_name = true) f "
        "JOIN read_parquet(?) da ON da.actor_key = f.actor1_key "
        "WHERE da.actor_name != '' "
        "GROUP BY da.actor_name ORDER BY events DESC LIMIT ?",
        params=[
            str(gold_dir / "fact_events" / "**" / "*.parquet"),
            str(gold_dir / "dim_actor" / "*.parquet"),
            limit,
        ],
    ).fetchall()
    return [(name, int(n)) for name, n in rows]


def gold_country_mentions(gold_dir: Path, country_code: str) -> int:
    """Sum of NumMentions for facts whose action location is a country."""
    import duckdb

    row = duckdb.sql(
        "SELECT coalesce(sum(f.num_mentions), 0) AS total "
        "FROM read_parquet(?, hive_partitioning = true, union_by_name = true) f "
        "JOIN read_parquet(?) dg ON dg.geo_key = f.action_geo_key "
        "WHERE dg.geo_country_code = ?",
        params=[
            str(gold_dir / "fact_events" / "**" / "*.parquet"),
            str(gold_dir / "dim_geography" / "*.parquet"),
            country_code,
        ],
    ).fetchone()
    return int(row[0])
