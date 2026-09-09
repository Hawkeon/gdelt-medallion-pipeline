"""Gold star schema builder (task 2.4): dim_actor / dim_geography (current-
state, NOT SCD2) + fact_events from Silver Parquet, via DuckDB.

Windowed flow: fget ALL Silver objects locally once (keeping the
event_date=X hive layout so the partition column survives), build the
dims ONCE over the whole Silver tree into the fixed current-state keys
gold/dim_actor/current.parquet + gold/dim_geography/current.parquet, then
loop the window's batches — each batch's fact rows into
gold/fact_events/event_date=X/{fname} via one DuckDB session — then move
the manifest row silverized -> gold_built per batch. `gold_build` is the
single-batch wrapper of the same path.

Idempotency: `run_gold` selects only status='silverized' rows (pre-filter,
same shape as silver), so reruns write nothing. A direct rebuild overwrites
the same object keys with identical content — the fingerprint over the
staged tree stays identical (task 2.4 DoD).

Dim keys: sha256 of the canonical field tuple (fields joined by \\x1f,
empty fields as ''). Empty actors/geographies are NOT materialized in dims;
fact rows LEFT JOIN them and get NULL FKs.
"""
import logging
import shutil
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
            # Dims are GLOBAL current-state: every build recomputes them over
            # ALL Silver objects, so an earlier batch's dims are never dropped
            # by a later batch's rebuild (2.4 multi-batch correctness).
            silver_dir = _fetch_silver_tree(client, bucket, Path(tmp))
            _build_star(
                silver_dir, batch_ts, source_md5, stage_root, Path(work_dir)
            )
        _upload_gold(client, bucket, stage_root)
    except Exception as exc:  # silver object missing / duckdb failure / upload failure
        logger.warning("gold build failed for batch %s: %s", batch_ts, exc)
        transition_status(conn, batch_ts, source_md5, OUTCOME_FAILED)
        return OUTCOME_FAILED
    transition_status(conn, batch_ts, source_md5, OUTCOME_GOLD_BUILT)
    return OUTCOME_GOLD_BUILT


def _fetch_silver_tree(client, bucket, dest: Path) -> Path:
    """fget ALL Silver parquet into dest, keeping hive dirs.

    Silver files store no event_date column (partitioned out by polars);
    keeping the event_date=X directory layout lets duckdb recover it with
    hive_partitioning=true.
    """
    objects = [
        o.object_name
        for o in client.list_objects(bucket, prefix=f"{SILVER_PREFIX}/", recursive=True)
        if o.object_name.endswith(".parquet")
    ]
    for key in objects:
        rel = Path(key[len(SILVER_PREFIX) + 1:])  # event_date=X/{fname}.parquet
        target = dest / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        client.fget_object(bucket, key, str(target))
    return dest


def _silver_glob(silver_dir: Path) -> str:
    return str(silver_dir / "**" / "*.parquet")


def _sniff_columns(con, silver_glob: str) -> set[str]:
    """Column names present in the silver schema (58 vs 61 cols)."""
    return {
        r[0]
        for r in con.execute(
            "SELECT * FROM read_parquet(?, hive_partitioning=true, union_by_name=true) LIMIT 0",
            [silver_glob],
        ).description
    }


def _build_dims(con, silver_dir: Path, have: set[str]) -> None:
    """Current-state dims over the WHOLE silver tree.

    Identical for every batch in a window, so a windowed run builds them
    once and reuses the in-memory tables for every batch's fact join.
    """
    silver_glob = _silver_glob(silver_dir)
    con.execute(
        f"""
        CREATE TABLE dim_actor AS
        WITH actors AS (
            SELECT {_cols_sql(_ACTOR1_PAIRS, "src")} FROM
                read_parquet(?, hive_partitioning=true, union_by_name=true) src
            UNION ALL
            SELECT {_cols_sql(_ACTOR2_PAIRS, "src")} FROM
                read_parquet(?, hive_partitioning=true, union_by_name=true) src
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
                read_parquet(?, hive_partitioning=true, union_by_name=true) src
            UNION ALL
            SELECT {_geo_col_sql(_GEO2_PAIRS, "src", have)} FROM
                read_parquet(?, hive_partitioning=true, union_by_name=true) src
            UNION ALL
            SELECT {_geo_col_sql(_GEO3_PAIRS, "src", have)} FROM
                read_parquet(?, hive_partitioning=true, union_by_name=true) src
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


def _build_fact(
    con,
    silver_dir: Path,
    have: set[str],
    batch_ts: datetime,
    source_md5: str,
    stage_root: Path,
    work_dir,
) -> list[Path]:
    """Stage one batch's fact rows into stage_root/fact_events.

    Returns the newly staged file paths (caller uploads them). The fact
    partition COPY goes to a fresh scratch dir — duckdb refuses a
    PARTITION_BY COPY into a non-empty dir — then the partition files
    move into the stage under the batch-identity filename, so two batches
    landing in the same event_date partition never overwrite.
    """
    fname = f"{batch_ts:%Y%m%d%H%M%S}-{source_md5[:8]}.parquet"
    batch_files = sorted(
        p for p in Path(silver_dir).rglob("*.parquet") if p.name == fname
    )
    if not batch_files:
        raise ValueError(f"no silver objects for batch {batch_ts} md5 {source_md5[:8]}…")
    fact_dir = stage_root / "fact_events"
    fact_dir.mkdir(parents=True, exist_ok=True)
    con.execute("DROP TABLE IF EXISTS fact_events")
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
        FROM read_parquet(?, hive_partitioning=true, union_by_name=true) s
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
        [str(Path(silver_dir) / f"**/{fname}")],
    )
    scratch = Path(tempfile.mkdtemp(dir=work_dir, prefix="gold-fact-"))
    con.execute(
        "COPY (SELECT * FROM fact_events) TO ? "
        "(FORMAT PARQUET, PARTITION_BY (event_date), COMPRESSION ZSTD)",
        [str(scratch)],
    )
    staged: list[Path] = []
    for part in scratch.rglob("*.parquet"):
        partition = part.parent.name  # event_date=YYYY-MM-DD
        target_dir = fact_dir / partition
        target_dir.mkdir(parents=True, exist_ok=True)
        target = target_dir / fname
        part.rename(target)
        staged.append(target)
    shutil.rmtree(scratch, ignore_errors=True)  # empty partition dirs only
    return staged


def _build_star(
    silver_dir: Path,
    batch_ts: datetime,
    source_md5: str,
    stage_root: Path,
    work_dir: Path,
) -> None:
    """Single-batch build (dims + fact) in a fresh DuckDB session."""
    import duckdb

    con = duckdb.connect()
    try:
        have = _sniff_columns(con, _silver_glob(silver_dir))
        _build_dims(con, silver_dir, have)
        _build_fact(
            con, silver_dir, have, batch_ts, source_md5, stage_root, work_dir
        )
        _stage_dims(con, stage_root)
    finally:
        con.close()


def _stage_dims(con, stage_root: Path) -> None:
    """Write both current-state dims to the stage (fixed current.parquet
    keys — a per-batch filename would leave N dim files holding the FULL
    current state, so glob readers would multiply counts per file)."""
    actor_file = stage_root / "dim_actor" / "current.parquet"
    geo_file = stage_root / "dim_geography" / "current.parquet"
    actor_file.parent.mkdir(parents=True, exist_ok=True)
    geo_file.parent.mkdir(parents=True, exist_ok=True)
    con.execute(
        "COPY (SELECT * FROM dim_actor) TO ? (FORMAT PARQUET, COMPRESSION ZSTD)",
        [str(actor_file)],
    )
    con.execute(
        "COPY (SELECT * FROM dim_geography) TO ? (FORMAT PARQUET, COMPRESSION ZSTD)",
        [str(geo_file)],
    )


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
    """Windowed bulk gold build; counts outcomes.

    The Silver tree is mirrored to the work dir ONCE and the dims are
    built ONCE over it (they are global current-state, identical for
    every batch in the window) — the per-batch work is then only this
    batch's fact join + upload, instead of per-batch full-tree mirror +
    full-stage upload (which degrades quadratically in batch count).
    Each batch is its own try/except: a bad batch transitions failed and
    the loop continues. Dims upload last, once — a crash mid-window
    leaves DB rows silverized and the run resumable (pre-filter re-runs
    everything not yet gold_built; identical dims/facts overwrite).
    """
    batches = select_goldable_batches(conn, since=since, until=until)
    counts: dict[str, int] = {OUTCOME_GOLD_BUILT: 0, OUTCOME_FAILED: 0}
    if not batches:
        return counts
    stage_root = Path(work_dir) / GOLD_STAGE_DIR
    import duckdb

    with tempfile.TemporaryDirectory(dir=work_dir, prefix="gold-silver-") as tmp:
        # Dims are GLOBAL current-state: computed over ALL Silver objects,
        # so an earlier batch's dims are never dropped by a later batch's
        # rebuild (2.4 multi-batch correctness).
        silver_dir = _fetch_silver_tree(client, bucket, Path(tmp))
        con = duckdb.connect()
        try:
            have = _sniff_columns(con, _silver_glob(silver_dir))
            _build_dims(con, silver_dir, have)
            for batch in batches:
                try:
                    staged = _build_fact(
                        con,
                        silver_dir,
                        have,
                        batch["batch_ts"],
                        batch["source_md5"],
                        stage_root,
                        Path(work_dir),
                    )
                    _upload_fact_files(client, bucket, stage_root, staged)
                    transition_status(
                        conn, batch["batch_ts"], batch["source_md5"], OUTCOME_GOLD_BUILT
                    )
                    counts[OUTCOME_GOLD_BUILT] += 1
                except Exception as exc:  # duckdb failure / upload failure
                    logger.warning(
                        "gold build failed for batch %s: %s", batch["batch_ts"], exc
                    )
                    transition_status(
                        conn, batch["batch_ts"], batch["source_md5"], OUTCOME_FAILED
                    )
                    counts[OUTCOME_FAILED] += 1
            # Dims land in the stage during the first batch — write them at
            # the end so one windowed run uploads them exactly once.
            if counts[OUTCOME_GOLD_BUILT]:
                _stage_dims(con, stage_root)
                _upload_dims(client, bucket, stage_root)
        finally:
            con.close()
    return counts


def _upload_fact_files(client, bucket, stage_root: Path, staged: list[Path]) -> None:
    """Upload only the new staged fact files (dims excluded — once, at end)."""
    for path in staged:
        key = f"{GOLD_PREFIX}/{path.relative_to(stage_root)}"
        client.fput_object(bucket, key, str(path))


def _upload_dims(client, bucket, stage_root: Path) -> None:
    for rel in ("dim_actor/current.parquet", "dim_geography/current.parquet"):
        client.fput_object(
            bucket, f"{GOLD_PREFIX}/{rel}", str(stage_root / rel)
        )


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
        FROM read_parquet(?, hive_partitioning=true, union_by_name=true)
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
