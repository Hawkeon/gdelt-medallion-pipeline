"""Gold star schema builder (task 2.4): dim_actor / dim_geography (current-
state, NOT SCD2) + fact_events from Silver Parquet, via DuckDB.

Flow per batch: find this batch's Silver objects in MinIO (filename carries
batch_ts + md5 prefix), fget them locally (keeping the event_date=X hive
layout so the partition column survives), build the star with DuckDB SQL,
upload gold/dim_actor/…, gold/dim_geography/…, gold/fact_events/
event_date=X/…, then move the manifest row silverized -> gold_built.

Idempotency: `run_gold` selects only status='silverized' rows (pre-filter,
same shape as silver), so reruns write nothing. A direct rebuild overwrites
the same object keys with identical content — the fingerprint over the
staged tree stays identical (task 2.4 DoD).

Dim keys: sha256 of the canonical field tuple (fields joined by \\x1f,
empty fields as ''). Empty actors/geographies are NOT materialized in dims;
fact rows LEFT JOIN them and get NULL FKs.
"""
import logging
import tempfile
from datetime import datetime
from pathlib import Path

from minio import Minio

from pipeline.manifest import canonical_row, transition_status

logger = logging.getLogger(__name__)

GOLD_PREFIX = "gold"
GOLD_STAGE_DIR = "gold_stage"
SILVER_PREFIX = "silver/events"

OUTCOME_GOLD_BUILT = "gold_built"
OUTCOME_FAILED = "failed"
OUTCOME_SKIPPED = "skipped"

# (silver column, dim column) pairs per block; actor2/geo blocks derive
# from the actor1 block by swapping the prefix.
_ACTOR1_PAIRS = (
    ("Actor1Code", "actor_code"),
    ("Actor1Name", "actor_name"),
    ("Actor1CountryCode", "actor_country_code"),
    ("Actor1KnownGroupCode", "actor_known_group_code"),
    ("Actor1EthnicCode", "actor_ethnic_code"),
    ("Actor1Religion1Code", "actor_religion1_code"),
    ("Actor1Religion2Code", "actor_religion2_code"),
    ("Actor1Type1Code", "actor_type1_code"),
    ("Actor1Type2Code", "actor_type2_code"),
    ("Actor1Type3Code", "actor_type3_code"),
)
_ACTOR2_PAIRS = tuple(
    ("Actor2" + src[len("Actor1"):], dst) for src, dst in _ACTOR1_PAIRS
)
_GEO1_PAIRS = (
    ("Actor1Geo_Type", "geo_type"),
    ("Actor1Geo_FullName", "geo_fullname"),
    ("Actor1Geo_CountryCode", "geo_country_code"),
    ("Actor1Geo_ADM1Code", "geo_adm1_code"),
    ("Actor1Geo_ADM2Code", "geo_adm2_code"),
    ("Actor1Geo_Lat", "geo_lat"),
    ("Actor1Geo_Long", "geo_long"),
    ("Actor1Geo_FeatureID", "geo_feature_id"),
)
_GEO2_PAIRS = tuple(
    ("Actor2Geo" + src[len("Actor1Geo"):], dst) for src, dst in _GEO1_PAIRS
)
_GEO3_PAIRS = tuple(
    ("ActionGeo" + src[len("Actor1Geo"):], dst) for src, dst in _GEO1_PAIRS
)


def _cols_sql(pairs, ref: str) -> str:
    return ", ".join(f'{ref}."{src}" AS {dst}' for src, dst in pairs)


def _hash_sql(cols: list[str], ref: str) -> str:
    """sha256 dim-key expression: COALESCE'd fields joined by \\x1f."""
    parts = ", ".join(
        f"COALESCE(CAST({ref}.\"{c}\" AS VARCHAR), '')" for c in cols
    )
    return f"sha256(concat_ws('\\x1f', {parts}))"


def _src_cols(pairs) -> list[str]:
    return [src for src, _ in pairs]


def _dim_cols(pairs) -> list[str]:
    return [dst for _, dst in pairs]


def _geo_col_sql(pairs, ref: str, have: set[str]) -> str:
    """Geo block select; ADM2Code (added 2026-08-29, 61-col schema) is
    NULL when absent from the silver file (58-col schema)."""
    parts = []
    for src, dst in pairs:
        if src in have:
            parts.append(f'{ref}."{src}" AS {dst}')
        elif dst == "geo_adm2_code":
            parts.append(f"CAST(NULL AS VARCHAR) AS {dst}")
        else:
            raise ValueError(f"silver schema missing expected column {src}")
    return ", ".join(parts)


def _geo_hash_sql(pairs, ref: str, have: set[str], use_dst: bool = False) -> str:
    """Hash over geo fields present in the schema; missing ADM2 hashes ''.

    use_dst=True hashes the renamed CTE columns (dim build); False hashes
    the raw silver columns (fact join side).
    """
    parts = []
    for src, dst in pairs:
        col = dst if use_dst else src
        if src in have:
            parts.append(f"COALESCE(CAST({ref}.\"{col}\" AS VARCHAR), '')")
        else:
            parts.append("''")
    return f"sha256(concat_ws('\\x1f', {', '.join(parts)}))"


def select_goldable_batches(
    conn, since: datetime | None = None, until: datetime | None = None
) -> list[dict]:
    """Manifest pre-filter: canonical rows with status 'silverized'."""
    clauses = ["status = 'silverized'"]
    params: list = []
    if since is not None:
        clauses.append("batch_ts >= %s")
        params.append(since)
    if until is not None:
        clauses.append("batch_ts <= %s")
        params.append(until)
    with conn.cursor() as cur:
        cur.execute(
            "SELECT DISTINCT ON (batch_ts) batch_ts, source_md5 "
            "FROM bronze_manifest "
            f"WHERE {' AND '.join(clauses)} "
            "ORDER BY batch_ts, revision DESC",
            params,
        )
        rows = cur.fetchall()
    return [{"batch_ts": r[0], "source_md5": r[1]} for r in rows]


def gold_build(
    conn, client: Minio, bucket: str, batch_ts: datetime, source_md5: str, work_dir
) -> str:
    """Build the gold star for one silverized batch. Returns an outcome."""
    row = canonical_row(conn, batch_ts)
    if row is None:
        raise ValueError(f"no manifest row for batch {batch_ts}")
    if row["status"] == OUTCOME_GOLD_BUILT:
        return OUTCOME_SKIPPED  # pre-filter is the gate; this guards direct calls
    if row["status"] != "silverized":
        raise ValueError(f"batch {batch_ts} not goldable: status={row['status']}")

    stage_root = Path(work_dir) / GOLD_STAGE_DIR
    try:
        with tempfile.TemporaryDirectory(dir=work_dir, prefix="gold-silver-") as tmp:
            silver_dir = _fetch_silver_objects(
                client, bucket, batch_ts, source_md5, Path(tmp)
            )
            _build_star(silver_dir, batch_ts, source_md5, stage_root)
        _upload_gold(client, bucket, stage_root)
    except Exception as exc:  # silver object missing / duckdb failure / upload failure
        logger.warning("gold build failed for batch %s: %s", batch_ts, exc)
        transition_status(conn, batch_ts, source_md5, OUTCOME_FAILED)
        return OUTCOME_FAILED
    transition_status(conn, batch_ts, source_md5, OUTCOME_GOLD_BUILT)
    return OUTCOME_GOLD_BUILT


def _fetch_silver_objects(
    client, bucket, batch_ts, source_md5, dest: Path
) -> Path:
    """fget this batch's Silver parquet into dest, keeping hive dirs.

    Silver files store no event_date column (partitioned out by polars);
    keeping the event_date=X directory layout lets duckdb recover it with
    hive_partitioning=true.
    """
    suffix = f"{batch_ts:%Y%m%d%H%M%S}-{source_md5[:8]}.parquet"
    objects = [
        o.object_name
        for o in client.list_objects(bucket, prefix=f"{SILVER_PREFIX}/", recursive=True)
        if o.object_name.endswith(suffix)
    ]
    if not objects:
        raise ValueError(f"no silver objects for batch {batch_ts} md5 {source_md5[:8]}…")
    for key in objects:
        rel = Path(key[len(SILVER_PREFIX) + 1:])  # event_date=X/{fname}.parquet
        target = dest / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        client.fget_object(bucket, key, str(target))
    return dest


def _build_star(silver_dir: Path, batch_ts: datetime, source_md5: str, stage_root: Path) -> None:
    """DuckDB SQL: dims + fact from the batch's silver files, staged locally."""
    import duckdb

    fname = f"{batch_ts:%Y%m%d%H%M%S}-{source_md5[:8]}.parquet"
    fact_dir = stage_root / "fact_events"
    actor_file = stage_root / "dim_actor" / fname
    geo_file = stage_root / "dim_geography" / fname
    fact_dir.mkdir(parents=True, exist_ok=True)
    actor_file.parent.mkdir(parents=True, exist_ok=True)
    geo_file.parent.mkdir(parents=True, exist_ok=True)

    silver_glob = str(silver_dir / "**" / "*.parquet")
    con = duckdb.connect()
    have = {
        r[0]
        for r in con.execute(
            "SELECT * FROM read_parquet(?, hive_partitioning=true) LIMIT 0",
            [silver_glob],
        ).description
    }
    try:
        con.execute(
            f"""
            CREATE TABLE dim_actor AS
            WITH actors AS (
                SELECT {_cols_sql(_ACTOR1_PAIRS, "src")} FROM
                    read_parquet(?, hive_partitioning=true) src
                UNION ALL
                SELECT {_cols_sql(_ACTOR2_PAIRS, "src")} FROM
                    read_parquet(?, hive_partitioning=true) src
            )
            SELECT {_hash_sql(_dim_cols(_ACTOR1_PAIRS), "actors")} AS actor_key,
                   actor_code, actor_name, actor_country_code,
                   actor_known_group_code, actor_ethnic_code,
                   actor_religion1_code, actor_religion2_code,
                   actor_type1_code, actor_type2_code, actor_type3_code
            FROM actors
            WHERE actor_code != '' OR actor_name != ''
            GROUP BY ALL
            """,
            [silver_glob, silver_glob],
        )
        con.execute(
            f"""
            CREATE TABLE dim_geography AS
            WITH geos AS (
                SELECT {_geo_col_sql(_GEO1_PAIRS, "src", have)} FROM
                    read_parquet(?, hive_partitioning=true) src
                UNION ALL
                SELECT {_geo_col_sql(_GEO2_PAIRS, "src", have)} FROM
                    read_parquet(?, hive_partitioning=true) src
                UNION ALL
                SELECT {_geo_col_sql(_GEO3_PAIRS, "src", have)} FROM
                    read_parquet(?, hive_partitioning=true) src
            )
            SELECT {_geo_hash_sql(_GEO1_PAIRS, "geos", have, use_dst=True)} AS geo_key,
                   geo_type, geo_fullname, geo_country_code, geo_adm1_code,
                   geo_adm2_code, geo_lat, geo_long, geo_feature_id
            FROM geos
            WHERE geo_country_code != '' OR geo_fullname != ''
            GROUP BY ALL
            """,
            [silver_glob, silver_glob, silver_glob],
        )
        # Fact: event_date last — duckdb requires partition columns at the end.
        con.execute(
            f"""
            CREATE TABLE fact_events AS
            SELECT
                s."GlobalEventID" AS global_event_id,
                s."IsRootEvent" AS is_root_event,
                s."EventCode" AS event_code,
                s."EventBaseCode" AS event_base_code,
                s."EventRootCode" AS event_root_code,
                s."QuadClass" AS quad_class,
                s."GoldsteinScale" AS goldstein_scale,
                s."NumMentions" AS num_mentions,
                s."NumSources" AS num_sources,
                s."NumArticles" AS num_articles,
                s."AvgTone" AS avg_tone,
                a1.actor_key AS actor1_key,
                a2.actor_key AS actor2_key,
                g1.geo_key AS actor1_geo_key,
                g2.geo_key AS actor2_geo_key,
                g3.geo_key AS action_geo_key,
                s."DATEADDED" AS date_added,
                s."SOURCEURL" AS source_url,
                s.batch_ts,
                s.ingest_ts,
                s._row_hash,
                s.event_date
            FROM read_parquet(?, hive_partitioning=true) s
            LEFT JOIN dim_actor a1
                ON {_hash_sql(_src_cols(_ACTOR1_PAIRS), "s")} = a1.actor_key
            LEFT JOIN dim_actor a2
                ON {_hash_sql(_src_cols(_ACTOR2_PAIRS), "s")} = a2.actor_key
            LEFT JOIN dim_geography g1
                ON {_geo_hash_sql(_GEO1_PAIRS, "s", have)} = g1.geo_key
            LEFT JOIN dim_geography g2
                ON {_geo_hash_sql(_GEO2_PAIRS, "s", have)} = g2.geo_key
            LEFT JOIN dim_geography g3
                ON {_geo_hash_sql(_GEO3_PAIRS, "s", have)} = g3.geo_key
            """,
            [silver_glob],
        )
        con.execute(
            "COPY (SELECT * FROM dim_actor) TO ? (FORMAT PARQUET, COMPRESSION ZSTD)",
            [str(actor_file)],
        )
        con.execute(
            "COPY (SELECT * FROM dim_geography) TO ? (FORMAT PARQUET, COMPRESSION ZSTD)",
            [str(geo_file)],
        )
        con.execute(
            "COPY (SELECT * FROM fact_events) TO ? "
            "(FORMAT PARQUET, PARTITION_BY (event_date), COMPRESSION ZSTD)",
            [str(fact_dir)],
        )
    finally:
        con.close()
    # Rename partition files so the key carries batch identity — two batches
    # landing in the same event_date partition must never overwrite.
    for staged in fact_dir.rglob("*.parquet"):
        staged.rename(staged.parent / fname)


def _upload_gold(client, bucket, stage_root: Path) -> None:
    """Upload the staged star to gold/… keys (layout mirrors stage tree)."""
    for staged in sorted(stage_root.rglob("*.parquet")):
        key = f"{GOLD_PREFIX}/{staged.relative_to(stage_root)}"
        client.fput_object(bucket, key, str(staged))


def run_gold(
    conn,
    client: Minio,
    bucket: str,
    work_dir,
    since: datetime | None = None,
    until: datetime | None = None,
) -> dict[str, int]:
    """Build gold for every pre-filter-selected batch; counts outcomes."""
    counts: dict[str, int] = {OUTCOME_GOLD_BUILT: 0, OUTCOME_FAILED: 0}
    for batch in select_goldable_batches(conn, since=since, until=until):
        outcome = gold_build(
            conn, client, bucket, batch["batch_ts"], batch["source_md5"], work_dir
        )
        counts[outcome] = counts.get(outcome, 0) + 1
    return counts


def fingerprint_gold(work_dir) -> dict:
    """Analytical fingerprint over the staged gold star (DuckDB read path).

    Returns {fact_row_count, distinct_global_event_ids, sum_num_mentions,
    dim_actor_count, dim_geo_count}.
    """
    import duckdb

    stage = Path(work_dir) / GOLD_STAGE_DIR
    fact = duckdb.sql(
        """
        SELECT count(*) AS fact_row_count,
               count(DISTINCT global_event_id) AS distinct_global_event_ids,
               sum(num_mentions)::BIGINT AS sum_num_mentions
        FROM read_parquet(?, hive_partitioning=true)
        """,
        params=[str(stage / "fact_events" / "**" / "*.parquet")],
    ).fetchone()
    actor = duckdb.sql(
        "SELECT count(*) FROM read_parquet(?)",
        params=[str(stage / "dim_actor" / "*.parquet")],
    ).fetchone()
    geo = duckdb.sql(
        "SELECT count(*) FROM read_parquet(?)",
        params=[str(stage / "dim_geography" / "*.parquet")],
    ).fetchone()
    return {
        "fact_row_count": int(fact[0]),
        "distinct_global_event_ids": int(fact[1]),
        "sum_num_mentions": int(fact[2]),
        "dim_actor_count": int(actor[0]),
        "dim_geo_count": int(geo[0]),
    }
