"""masterfilelist snapshot collector — core logic (Airflow-free, testable).

Parses `size md5 url` lines from masterfilelist.txt, keeps only events export
files (`.export.CSV.zip` — v1 scope; mentions/gkg excluded) within a rolling
window, and persists them to `masterfilelist_snapshots`.

Window rationale: the full masterfilelist is ~127 MB / 1.19M lines (2026-08-27);
an unfiltered snapshot every 15 min would insert ~114M rows/day. A 14-day
rolling window keeps ~1.3k rows per snapshot — enough for publication-behavior
analysis (gap rate, late-publish, md5 replacement). Task 0.2b validates the
window size against real data.
"""
import logging
import re
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

logger = logging.getLogger(__name__)

# Matches the trailing "YYYYMMDDHHMMSS.export.CSV.zip" and captures the batch id.
_EXPORT_URL_RE = re.compile(r"(\d{14})\.export\.CSV\.zip$")


@dataclass(frozen=True)
class SnapshotRow:
    batch_ts: datetime
    url: str
    size: int
    md5: str


def parse_line(line: str) -> SnapshotRow | None:
    """Parse one masterfilelist line: `<size> <md5> <url>`.

    Returns None for non-event files (mentions/gkg) and malformed lines —
    caller skips them.
    """
    parts = line.split()
    if len(parts) != 3:
        return None
    size_str, md5, url = parts
    match = _EXPORT_URL_RE.search(url)
    if not match:
        return None
    try:
        size = int(size_str)
        batch_ts = datetime.strptime(match.group(1), "%Y%m%d%H%M%S").replace(
            tzinfo=UTC
        )
    except ValueError:
        logger.warning("Unparseable masterfilelist line: %r", line)
        return None
    return SnapshotRow(batch_ts=batch_ts, url=url, size=size, md5=md5)


def filter_window(
    rows: list[SnapshotRow], now: datetime, window_days: int
) -> list[SnapshotRow]:
    """Keep rows whose batch_ts is within `window_days` of `now` (inclusive)."""
    cutoff = now - timedelta(days=window_days)
    return [row for row in rows if row.batch_ts >= cutoff]


def insert_snapshot(
    conn, snapshot_ts: datetime, rows: list[SnapshotRow]
) -> int:
    """Persist one snapshot. PK (snapshot_ts, batch_ts, url) + ON CONFLICT DO
    NOTHING makes retries of the same snapshot idempotent. Returns rows inserted.
    """
    if not rows:
        return 0
    # Single multi-VALUES statement: ON CONFLICT DO NOTHING keeps retries
    # idempotent; rowcount reports actually-inserted rows.
    values_sql = ", ".join("(%s, %s, %s, %s, %s)" for _ in rows)
    params = [
        value
        for row in rows
        for value in (snapshot_ts, row.batch_ts, row.url, row.size, row.md5)
    ]
    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO masterfilelist_snapshots (snapshot_ts, batch_ts, url, size, md5) "
            f"VALUES {values_sql} "
            "ON CONFLICT DO NOTHING",
            params,
        )
        return cur.rowcount  # read before cursor context exits (-1 after close)


def collect_snapshot(
    conn, lines, snapshot_ts: datetime, window_days: int
) -> tuple[int, int]:
    """Parse + filter + insert one snapshot. Returns (parsed, inserted)."""
    rows = [row for row in (parse_line(line) for line in lines) if row is not None]
    kept = filter_window(rows, now=snapshot_ts, window_days=window_days)
    return len(kept), insert_snapshot(conn, snapshot_ts, kept)


def fetch_lines(url: str, timeout: int = 300):
    """Stream masterfilelist.txt line by line (127 MB — do not buffer whole)."""
    import requests

    with requests.get(url, stream=True, timeout=timeout) as response:
        response.raise_for_status()
        yield from (line for line in response.iter_lines(decode_unicode=True) if line)
