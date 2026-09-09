"""Chunk planning for the download DAG (task 1.5).

One mapped task = one chunk of N slots. Total HTTP parallelism =
mapped_tasks × aiohttp_concurrency (config.concurrency). Airflow caps
mapped task instances at max_map_length — the effective chunk size grows
to respect the cap, so a 2880-slot backfill never exceeds it.
"""
import math
from datetime import datetime

# Airflow core.max_map_length default; keep in sync with the airflow.cfg.
MAX_MAP_LENGTH = 1024


def plan_chunks(total: int, chunk_size: int, max_chunks: int = MAX_MAP_LENGTH) -> list[list[int]]:
    """Split `total` items into contiguous index chunks.

    Every index in [0, total) appears exactly once. If the natural chunking
    would produce more than max_chunks chunks, chunk_size grows instead.
    """
    if total <= 0:
        return []
    if chunk_size <= 0:
        raise ValueError(f"chunk_size must be positive, got {chunk_size}")
    effective = max(chunk_size, math.ceil(total / max_chunks))
    return [
        list(range(i, min(i + effective, total)))
        for i in range(0, total, effective)
    ]


def normalize_batches(batches: list[dict]) -> list[dict]:
    """XCom JSON round-trips datetimes to strings — parse them back.

    Airflow serializes task outputs to JSON; datetime objects arrive at the
    mapped worker as ISO strings. The worker needs real datetimes for
    bronze_key formatting and grace-period age math.
    """
    normalized = []
    for batch in batches:
        copy = dict(batch)
        for key in ("batch_ts", "created_ts"):
            value = copy.get(key)
            if isinstance(value, str):
                copy[key] = datetime.fromisoformat(value)
        normalized.append(copy)
    return normalized
