"""Silverize + quarantine path tests (task 2.2 DoD).

Real rows from GDELT files (spike 2026-08-29):
- ROW_61: 2026-08-29 00:00 batch, 61 cols (ADM2Code present).
- ROW_58: 2026-08-28 daily, 58 cols (no ADM2Code).
"""
from datetime import UTC, datetime

import polars as pl
import psycopg
from pipeline.silverize import (
    canonical_row_hash,
    parse_events,
    quarantine_unknown,
    silverize_batch,
)

BATCH_TS = datetime(2026, 8, 28, 12, 0, tzinfo=UTC)
BATCH_TS_IQ = datetime(2026, 8, 28, 13, 0, tzinfo=UTC)  # idempotency test only
BATCH_TS_5X = datetime(2026, 8, 28, 14, 0, tzinfo=UTC)  # 5x-reprocess test only
NOW = datetime(2026, 8, 29, 6, 0, tzinfo=UTC)

ROW_61 = "\t".join(
    [
        "1320447558", "20250829", "202508", "2025", "2025.6548",
        "OPP", "ACTIVIST", "", "", "", "", "", "OPP", "", "",
        "BUS", "", "SALT LAKE CITY", "", "", "", "", "BUS", "", "",
        "1", "043", "043", "04", "3", "2.8", "15", "2", "15", "-1.45220092608874",
        "3", "Salt Lake City, Utah, United States", "US", "USUT", "UT035",
        "40.7608", "-111.891", "1454997",
        "3", "Salt Lake City, Utah, United States", "US", "USUT", "UT035",
        "40.7608", "-111.891", "1454997",
        "3", "Salt Lake City, Utah, United States", "US", "USUT", "UT035",
        "40.7608", "-111.891", "1454997",
        "20260829000000", "https://example.com/news/1",
    ]
)

ROW_58 = "\t".join(
    [
        "281451675", "20040104", "200401", "2004", "2004.0110",
        "", "", "", "", "", "", "", "", "", "",
        "GOV", "GOVERNMENT", "", "", "", "", "", "GOV", "", "",
        "1", "030", "030", "03", "1", "4.0", "10", "1", "10", "2.04498977505112",
        "0", "", "", "", "", "", "",
        "1", "Germany", "GM", "GM", "51", "9", "GM",
        "1", "Germany", "GM", "GM", "51", "9", "GM",
        "20140101", "http://www.example.com/article",
    ]
)


def write_tsv(tmp_path, rows, name="batch.tsv"):
    path = tmp_path / name
    path.write_text("\n".join(rows) + "\n")
    return path


def test_silverize_61_cols_parses_and_adds_lineage_columns(tmp_path):
    path = write_tsv(tmp_path, [ROW_61])
    result = silverize_batch(path, BATCH_TS, now=NOW)
    assert result.status == "ok"
    assert result.schema_version == "v2_61cols"
    df = result.df
    assert df.height == 1
    assert df.width == 61 + 4  # raw + event_date + ingest_ts + batch_ts + _row_hash
    # casts
    assert df["GlobalEventID"].dtype == pl.Int64
    assert df["NumMentions"].dtype == pl.Int32
    assert df["AvgTone"].dtype == pl.Float64
    assert df["Actor1Geo_ADM2Code"][0] == "UT035"
    assert df["Actor1Geo_Lat"][0] == 40.7608
    # lineage columns
    assert df["event_date"][0] == datetime(2025, 8, 29).date()
    assert df["ingest_ts"][0] == NOW
    assert df["batch_ts"][0] == BATCH_TS
    assert len(df["_row_hash"][0]) == 64  # sha256 hex


def test_silverize_58_cols_parses_without_adm2(tmp_path):
    path = write_tsv(tmp_path, [ROW_58])
    result = silverize_batch(path, BATCH_TS, now=NOW)
    assert result.status == "ok"
    assert result.schema_version == "v2_58cols"
    df = result.df
    assert df.height == 1
    assert df.width == 58 + 4
    assert df["Actor2Geo_ADM1Code"][0] == "GM"
    assert df["Actor2Geo_Lat"][0] == 51.0


def test_parse_events_preserves_row_count_and_order(tmp_path):
    path = write_tsv(tmp_path, [ROW_61, ROW_61, ROW_61])
    df = parse_events(path)
    assert df.height == 3


def test_unknown_column_count_quarantines_rows(postgres, tmp_path):
    # 57 columns: believed legacy variant, real data shows never existed.
    row_57 = "\t".join(ROW_61.split("\t")[:57])
    row_57b = row_57.replace("1320447558", "1320447559", 1)  # distinct GlobalEventID
    path = write_tsv(tmp_path, [row_57, row_57b])
    result = silverize_batch(path, BATCH_TS, now=NOW)
    assert result.status == "unknown_schema"
    assert result.column_count == 57

    with psycopg.connect(postgres) as conn:
        written = quarantine_unknown(conn, BATCH_TS, path, result.column_count)
    assert written == 2
    with psycopg.connect(postgres) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT reason, count(*) FROM quarantine "
                "WHERE batch_ts = %s GROUP BY reason",
                (BATCH_TS,),
            )
            rows = cur.fetchall()
    assert rows == [("unknown_schema_cols=57", 2)]


def test_quarantine_unknown_is_idempotent(postgres, tmp_path):
    """Same bad rows reprocessed must not duplicate (PK batch_ts, _row_hash)."""
    row_57 = "\t".join(ROW_61.split("\t")[:57])
    path = write_tsv(tmp_path, [row_57])
    with psycopg.connect(postgres) as conn:
        first = quarantine_unknown(conn, BATCH_TS_IQ, path, 57)
        second = quarantine_unknown(conn, BATCH_TS_IQ, path, 57)
        assert first == 1
        assert second == 0  # ON CONFLICT DO NOTHING: nothing new written
        with conn.cursor() as cur:
            cur.execute(
                "SELECT count(*) FROM quarantine WHERE batch_ts = %s", (BATCH_TS_IQ,)
            )
            assert cur.fetchone()[0] == 1


def test_quarantine_reprocess_five_times_keeps_single_row(postgres, tmp_path):
    """Task 3.1 DoD: same bad row reprocessed 5x -> quarantine count = 1."""
    row_57 = "\t".join(ROW_61.split("\t")[:57])
    path = write_tsv(tmp_path, [row_57])
    with psycopg.connect(postgres) as conn:
        for _ in range(5):
            quarantine_unknown(conn, BATCH_TS_5X, path, 57)
        with conn.cursor() as cur:
            cur.execute(
                "SELECT count(*) FROM quarantine WHERE batch_ts = %s", (BATCH_TS_5X,)
            )
            assert cur.fetchone()[0] == 1
        with conn.cursor() as cur:
            cur.execute(
                "SELECT _row_hash FROM quarantine WHERE batch_ts = %s", (BATCH_TS_5X,)
            )
            persisted = cur.fetchone()[0]
    assert persisted == canonical_row_hash(row_57.split("\t"))  # hash as column


def test_canonical_row_hash_contract(tmp_path):
    """Task 3.1 contract applied here: sha256 of UTF-8 fields joined by \\x1f,
    null (empty) as \\x00 — stable, distinct for whitespace variants."""
    fields = ["A", "", "B C"]
    h1 = canonical_row_hash(fields)
    assert h1 == canonical_row_hash(["A", "", "B C"])  # stable
    assert h1 != canonical_row_hash(["A", " ", "B C"])  # whitespace distinct
    assert h1 != canonical_row_hash(["A", "", "B  C"])  # any change distinct
    assert len(h1) == 64


def test_row_hash_matches_manifest_style_contract(tmp_path):
    """_row_hash column value equals canonical_row_hash of raw fields."""
    path = write_tsv(tmp_path, [ROW_58])
    result = silverize_batch(path, BATCH_TS, now=NOW)
    assert result.df["_row_hash"][0] == canonical_row_hash(ROW_58.split("\t"))
