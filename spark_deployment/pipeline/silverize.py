"""Polars silverize (task 2.2): TSV parse, cast, lineage columns.

Schema resolution is registry-driven (pipeline.registry) — column count
of the first row picks the spec. Unknown counts never parse with a
guessed schema: they return status='unknown_schema' and the caller
writes the batch to quarantine (quarantine_unknown) + drift path.

_row_hash follows the task 3.1 canonicalization contract:
sha256 over raw field values, UTF-8, joined by \\x1f, empty field as
\\x00 — never Python repr. Computed on the RAW row, before casting.
"""
import hashlib
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import polars as pl

from pipeline.registry import UnknownSchema, resolve_schema

NULL_MARKER = "\x00"
FIELD_SEPARATOR = "\x1f"


def canonical_row_hash(fields: list[str]) -> str:
    """sha256 of UTF-8 fields joined by \\x1f, empty field as \\x00."""
    joined = FIELD_SEPARATOR.join(f if f != "" else NULL_MARKER for f in fields)
    return hashlib.sha256(joined.encode("utf-8")).hexdigest()


def detect_column_count(path: Path) -> int:
    """Column count of the first line (GDELT events TSV has no header)."""
    with open(path, "rb") as f:
        first = f.readline().decode("utf-8", errors="replace").rstrip("\r\n")
    return first.count("\t") + 1


def parse_events(path: Path) -> pl.DataFrame:
    """Parse a GDELT events TSV per the registry-resolved schema."""
    spec = resolve_schema(detect_column_count(path))
    return pl.read_csv(
        path,
        separator="\t",
        has_header=False,
        new_columns=list(spec.column_names),
        schema_overrides=spec.mapping,
        ignore_errors=True,  # empty/garbage cells -> null, never a batch failure
    )


def _raw_lines(path: Path) -> list[str]:
    return path.read_text(encoding="utf-8", errors="replace").rstrip("\n").split("\n")


@dataclass
class ParseResult:
    """Outcome of one silverize attempt."""

    status: str  # 'ok' | 'unknown_schema'
    schema_version: str | None = None
    column_count: int | None = None
    df: pl.DataFrame | None = None


def silverize_batch(
    path: Path,
    batch_ts: datetime,
    now: datetime | None = None,
) -> ParseResult:
    """Silverize one batch TSV: registry resolve, cast, lineage columns.

    Known schema -> status 'ok' with a DataFrame carrying the raw columns
    plus event_date / ingest_ts / batch_ts / _row_hash.
    Unknown column count -> status 'unknown_schema' (no df); caller
    quarantines via quarantine_unknown and emits the drift event.
    """
    count = detect_column_count(path)
    try:
        spec = resolve_schema(count)
    except UnknownSchema:
        return ParseResult(status="unknown_schema", column_count=count)
    if now is None:
        now = datetime.now(UTC)
    df = parse_events(path)
    df = df.with_columns(
        pl.col("Day").cast(pl.Utf8).str.to_date("%Y%m%d").alias("event_date"),
        pl.lit(now).cast(pl.Datetime("us", "UTC")).alias("ingest_ts"),
        pl.lit(batch_ts).cast(pl.Datetime("us", "UTC")).alias("batch_ts"),
        pl.Series(
            "_row_hash",
            [canonical_row_hash(line.split("\t")) for line in _raw_lines(path)],
        ),
    )
    return ParseResult(
        status="ok", schema_version=spec.schema_version, column_count=count, df=df
    )


def quarantine_unknown(
    conn, batch_ts: datetime, path: Path, column_count: int
) -> int:
    """Write every raw row of an unknown-schema batch to quarantine.

    Dedup on (batch_ts, _row_hash) — reprocessing the same bad batch
    never duplicates rows. Returns the number of rows written.
    """
    reason = f"unknown_schema_cols={column_count}"
    rows = [
        (batch_ts, canonical_row_hash(line.split("\t")), line, reason)
        for line in _raw_lines(path)
    ]
    with conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO quarantine (batch_ts, _row_hash, raw_row, reason) "
            "VALUES (%s, %s, %s, %s) ON CONFLICT DO NOTHING",
            rows,
        )
        written = cur.rowcount
    conn.commit()
    return written
