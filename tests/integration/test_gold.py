"""Gold star schema tests (task 2.4 DoD): dim_actor / dim_geography
(current-state, not SCD2), fact_events with lineage columns, event_date
partitions, 3× rebuild fingerprint, dim key uniqueness.

Silver objects are produced by the real silver path (run_silver) first;
gold then reads them back from MinIO, builds the star locally, uploads
gold/… and moves the manifest row silverized -> gold_built.
"""
import hashlib
import io
import zipfile
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import psycopg
from minio import Minio
from pipeline.downloader import bronze_key
from pipeline.gold import (
    fingerprint_gold,
    gold_build,
    run_gold,
    select_goldable_batches,
)
from pipeline.manifest import canonical_row, register_batch
from pipeline.silver import run_silver

ACCESS_KEY = "gdetl"
SECRET_KEY = "gdetlsecret"
# Module-dedicated bucket: gold dims are global over the whole silver
# tree in this bucket — foreign files' silver objects would add dim rows.
BUCKET = "bronze-goldtest"

# Aug 13 is unused by every other test file (checked 2026-08-30).
# Fresh batch_ts per test: reusing one would create a second revision-1
# manifest row for a different md5 and make DISTINCT ON ambiguous.
G_S1 = datetime(2026, 8, 13, 0, 0, tzinfo=UTC)
G_S2 = datetime(2026, 8, 13, 0, 15, tzinfo=UTC)
G_S3 = datetime(2026, 8, 13, 0, 30, tzinfo=UTC)
G_S4 = datetime(2026, 8, 13, 0, 45, tzinfo=UTC)
WINDOW = (datetime(2026, 8, 13, 0, 0, tzinfo=UTC), datetime(2026, 8, 13, 1, 0, tzinfo=UTC))

# 58-col rows. ROW_G1: actor2 = actor1 (same tuple) -> dim dedup target.
# ROW_G2: empty actor2 -> fact.actor2_key must be NULL; Berlin geos.
ROW_G1 = "\t".join(
    [
        "111100001", "20250813", "202508", "2025", "2025.6178",
        "BUS", "Acme Bank", "USA", "", "", "", "", "BUS", "", "",
        "BUS", "Acme Bank", "USA", "", "", "", "", "BUS", "", "",
        "1", "040", "040", "04", "1", "-2.0", "10", "1", "10", "-1.5",
        "1", "Washington, District of Columbia, United States", "US", "USDC",
        "38.895", "-77.036", "531871",
        "1", "Washington, District of Columbia, United States", "US", "USDC",
        "38.895", "-77.036", "531871",
        "1", "Washington, District of Columbia, United States", "US", "USDC",
        "38.895", "-77.036", "531871",
        "20260813000000", "https://example.com/gold/1",
    ]
)
ROW_G2 = "\t".join(
    [
        "111100002", "20250813", "202508", "2025", "2025.6178",
        "GOV", "Government", "USA", "", "", "", "", "GOV", "", "",
        "", "", "", "", "", "", "", "", "", "",
        "1", "043", "043", "04", "3", "2.8", "5", "1", "5", "1.5",
        "1", "Berlin, Berlin, Germany", "GM", "GM", "52.516", "13.400", "2950159",
        "1", "Berlin, Berlin, Germany", "GM", "GM", "52.516", "13.400", "2950159",
        "1", "Berlin, Berlin, Germany", "GM", "GM", "52.516", "13.400", "2950159",
        "20260813001500", "https://example.com/gold/2",
    ]
)


def md5(body: bytes) -> str:
    return hashlib.md5(body).hexdigest()


def client(endpoint: str) -> Minio:
    return Minio(
        endpoint.replace("http://", ""),
        access_key=ACCESS_KEY,
        secret_key=SECRET_KEY,
        secure=False,
    )


def make_bucket(minio_client: Minio) -> None:
    if not minio_client.bucket_exists(BUCKET):
        minio_client.make_bucket(BUCKET)


def make_zip(rows: list[str]) -> bytes:
    buf = zipfile.ZipFile(
        "/tmp/gdelt-gold-test.zip", "w", zipfile.ZIP_DEFLATED
    )
    buf.writestr("batch.export.CSV", "\n".join(rows) + "\n")
    buf.close()
    return Path("/tmp/gdelt-gold-test.zip").read_bytes()


def upload_bronze_zip(minio_client: Minio, batch_ts, rows: list[str]) -> str:
    body = make_zip(rows)
    key = bronze_key(batch_ts, md5(body))
    minio_client.put_object(BUCKET, key, io.BytesIO(body), length=len(body))
    return md5(body)


def forge_downloaded(conn, batch_ts, source_md5):
    register_batch(conn, batch_ts, f"http://gdelt/{batch_ts:%Y%m%d%H%M%S}.zip", source_md5)
    with conn.cursor() as cur:
        cur.execute(
            "UPDATE bronze_manifest SET status = 'downloaded' WHERE batch_ts = %s",
            (batch_ts,),
        )


def setup_silverized(conn, minio_client, batch_ts, rows, tmp_path) -> str:
    """Real silver path: bronze zip -> run_silver. Returns source_md5."""
    source_md5 = upload_bronze_zip(minio_client, batch_ts, rows)
    forge_downloaded(conn, batch_ts, source_md5)
    run_silver(conn, minio_client, BUCKET, tmp_path, *WINDOW)
    return source_md5


def gold_objects(minio_client, batch_ts, source_md5) -> list[str]:
    # Batch-identity suffix matches fact files only — dims live under the
    # fixed current.parquet keys.
    suffix = f"{batch_ts:%Y%m%d%H%M%S}-{source_md5[:8]}.parquet"
    return [
        o.object_name
        for o in minio_client.list_objects(BUCKET, prefix="gold/", recursive=True)
        if o.object_name.endswith(suffix)
    ]


def test_gold_build_creates_star_schema_and_marks_gold_built(
    postgres, minio, tmp_path
):
    minio_client = client(minio)
    make_bucket(minio_client)
    with psycopg.connect(postgres) as conn:
        source_md5 = setup_silverized(conn, minio_client, G_S1, [ROW_G1], tmp_path)
        outcome = gold_build(conn, minio_client, BUCKET, G_S1, source_md5, tmp_path)
        assert outcome == "gold_built"
        assert canonical_row(conn, G_S1)["status"] == "gold_built"
    all_objs = {
        o.object_name
        for o in minio_client.list_objects(BUCKET, prefix="gold/", recursive=True)
    }
    # Dims are current-state tables under one fixed key — every build
    # overwrites them, so a glob over dim_actor/* never multiplies rows.
    assert "gold/dim_actor/current.parquet" in all_objs
    assert "gold/dim_geography/current.parquet" in all_objs
    fact_objs = [
        o for o in gold_objects(minio_client, G_S1, source_md5)
        if o.startswith("gold/fact_events/event_date=2025-08-13/")
    ]
    assert len(fact_objs) == 1  # fact keeps the per-batch identity filename


def test_dim_key_uniqueness_and_fact_join(postgres, minio, tmp_path):
    minio_client = client(minio)
    make_bucket(minio_client)
    with psycopg.connect(postgres) as conn:
        setup_silverized(conn, minio_client, G_S2, [ROW_G1, ROW_G2], tmp_path)
        run_gold(conn, minio_client, BUCKET, tmp_path, *WINDOW)
    stage = tmp_path / "gold_stage"
    with duckdb.connect() as con:
        actors = con.sql(
            "SELECT * FROM read_parquet(?)",
            params=[str(stage / "dim_actor" / "*.parquet")],
        ).fetchall()
        geos = con.sql(
            "SELECT * FROM read_parquet(?)",
            params=[str(stage / "dim_geography" / "*.parquet")],
        ).fetchall()
        fact = con.sql(
            """
            SELECT global_event_id, actor1_key, actor2_key
            FROM read_parquet(?, hive_partitioning=true)
            ORDER BY global_event_id
            """,
            params=[str(stage / "fact_events" / "**" / "*.parquet")],
        ).fetchall()
    # Acme tuple appears as actor1 AND actor2 in ROW_G1 — one dim row.
    assert len(actors) == 2
    assert len(geos) == 2  # Washington + Berlin, each seen 3× (geo blocks)
    assert len(fact) == 2
    assert fact[0][0] == 111100001
    assert fact[0][1] == fact[0][2]  # same tuple -> same actor_key
    assert fact[1][2] is None  # ROW_G2 actor2 empty -> NULL FK


def test_gold_fingerprint_identical_across_three_rebuilds(postgres, minio, tmp_path):
    minio_client = client(minio)
    make_bucket(minio_client)
    with psycopg.connect(postgres) as conn:
        setup_silverized(conn, minio_client, G_S3, [ROW_G1, ROW_G2], tmp_path)
        expected = {
            "fact_row_count": 2,
            "distinct_global_event_ids": 2,
            "dim_actor_count": 2,
            "dim_geo_count": 2,
            "sum_num_mentions": 15,
        }
        fingerprints = []
        for _ in range(3):
            run_gold(conn, minio_client, BUCKET, tmp_path, *WINDOW)
            fingerprints.append(fingerprint_gold(tmp_path))
        assert fingerprints[0] == expected
        assert fingerprints == [fingerprints[0]] * 3  # 3× rebuild identical


def test_manifest_prefilter_skips_gold_built_batches(postgres, minio, tmp_path):
    minio_client = client(minio)
    make_bucket(minio_client)
    with psycopg.connect(postgres) as conn:
        setup_silverized(conn, minio_client, G_S4, [ROW_G1], tmp_path)
        first = run_gold(conn, minio_client, BUCKET, tmp_path, *WINDOW)
        assert first["gold_built"] == 1
        assert select_goldable_batches(conn, *WINDOW) == []
        second = run_gold(conn, minio_client, BUCKET, tmp_path, *WINDOW)
        assert second["gold_built"] == 0  # pre-filter: nothing rebuilt
