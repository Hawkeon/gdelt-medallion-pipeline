"""DuckDB read path (task 4.1 DoD): SELECT against silver/fact succeeds.

End-to-end: real silver + gold objects built via run_silver/run_gold,
fget'd into a local tree preserving the hive layout (event_date=X in the
path — same as gold.py does), then analyst sample queries run over the
tree via pipeline.query. The tree layout mirrors what analysts get when
they mirror MinIO prefixes.
"""
from datetime import UTC, datetime
from pathlib import Path

import psycopg
from minio import Minio
from pipeline.gold import run_gold
from pipeline.manifest import register_batch
from pipeline.silver import run_silver

ACCESS_KEY = "gdetl"
SECRET_KEY = "gdetlsecret"
# Module-dedicated bucket: read-path tests mirror whole prefixes, so other
# files' objects in the shared container bucket would pollute the tree.
BUCKET = "bronze-readpath"

# Aug 7 is unused by every other test file (checked 2026-08-31).
R_S1 = datetime(2026, 8, 7, 0, 0, tzinfo=UTC)
R_S2 = datetime(2026, 8, 7, 0, 15, tzinfo=UTC)
WINDOW = (datetime(2026, 8, 7, 0, 0, tzinfo=UTC), datetime(2026, 8, 7, 1, 0, tzinfo=UTC))

ROW_BASE = "\t".join(
    [
        "111000001", "20250807", "202508", "2025", "2025.6178",
        "GOV", "Government", "USA", "", "", "", "", "GOV", "", "",
        "BUS", "Acme Bank", "USA", "", "", "", "", "BUS", "", "",
        "1", "040", "040", "04", "1", "-2.0", "10", "1", "10", "-1.5",
        "1", "Washington, District of Columbia, United States", "US", "USDC",
        "38.895", "-77.036", "531871",
        "1", "Washington, District of Columbia, United States", "US", "USDC",
        "38.895", "-77.036", "531871",
        "1", "Washington, District of Columbia, United States", "US", "USDC",
        "38.895", "-77.036", "531871",
        "20260807000000", "https://example.com/read/1",
    ]
)
# Batch 2: same actor pair (dim dedup target), different event date.
ROW_R2 = ROW_BASE.replace("111000001", "111000002", 1).replace(
    "20250807", "20250731", 1
).replace("20260807000000", "20260807001500", 1).replace(
    "https://example.com/read/1", "https://example.com/read/2", 1
)


def md5(body: bytes) -> str:
    import hashlib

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
    import zipfile

    buf = zipfile.ZipFile("/tmp/gdelt-read-test.zip", "w", zipfile.ZIP_DEFLATED)
    buf.writestr("batch.export.CSV", "\n".join(rows) + "\n")
    buf.close()
    return Path("/tmp/gdelt-read-test.zip").read_bytes()


def upload_bronze_zip(minio_client: Minio, batch_ts, rows: list[str]) -> str:
    import io

    from pipeline.downloader import bronze_key

    body = make_zip(rows)
    source_md5 = md5(body)
    minio_client.put_object(
        BUCKET, bronze_key(batch_ts, source_md5), io.BytesIO(body), length=len(body)
    )
    return source_md5


def build_silver_and_gold(postgres, minio, tmp_path) -> tuple[str, str]:
    """run_silver + run_gold over two batches; returns (md5_a, md5_b)."""
    minio_client = client(minio)
    make_bucket(minio_client)
    md5_a = upload_bronze_zip(minio_client, R_S1, [ROW_BASE])
    md5_b = upload_bronze_zip(minio_client, R_S2, [ROW_R2])
    with psycopg.connect(postgres) as conn:
        register_batch(conn, R_S1, "http://gdelt/a.zip", md5_a)
        register_batch(conn, R_S2, "http://gdelt/b.zip", md5_b)
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE bronze_manifest SET status = 'downloaded' "
                "WHERE batch_ts IN (%s, %s)",
                (R_S1, R_S2),
            )
        assert run_silver(conn, minio_client, BUCKET, tmp_path, *WINDOW) == {
            "silverized": 2,
            "failed": 0,
        }
        assert run_gold(conn, minio_client, BUCKET, tmp_path, *WINDOW) == {
            "gold_built": 2,
            "failed": 0,
        }
    return md5_a, md5_b


def mirror_tree(minio_client: Minio, tmp_path: Path, prefix: str) -> Path:
    """fget prefix objects into a local tree keeping relative layout."""
    root = tmp_path / prefix.replace("/", "_")
    for obj in minio_client.list_objects(BUCKET, prefix=prefix, recursive=True):
        dest = root / obj.object_name.removeprefix(prefix).lstrip("/")
        dest.parent.mkdir(parents=True, exist_ok=True)
        minio_client.fget_object(BUCKET, obj.object_name, str(dest))
    return root


def test_silver_read_path_queries(postgres, minio, tmp_path):
    from pipeline.query import silver_daily_counts

    build_silver_and_gold(postgres, minio, tmp_path)
    tree = mirror_tree(client(minio), tmp_path, "silver/events/")
    counts = silver_daily_counts(tree)
    assert counts == [("2025-07-31", 1), ("2025-08-07", 1)]


def test_gold_read_path_queries(postgres, minio, tmp_path):
    from pipeline.query import gold_country_mentions, gold_top_actors

    build_silver_and_gold(postgres, minio, tmp_path)
    tree = mirror_tree(client(minio), tmp_path, "gold/")
    # dim_actor dedups the shared (Government, Acme Bank) actor pair: 2 facts
    # reference 1 actor row.
    top = gold_top_actors(tree)
    assert top[0][0] in ("Government", "Acme Bank")
    assert top[0][1] == 2  # event count across both batches
    # only the USA row carries NumMentions into fact_events
    assert gold_country_mentions(tree, "US") > 0
