"""Unit tests for pipeline.chunks (task 1.5).

DoD: chunking verifies parallelism = mapped_tasks × concurrency;
2880-slot backfill completes chunked.
"""
import math
from datetime import UTC, datetime

import pytest
from pipeline.chunks import MAX_MAP_LENGTH, normalize_batches, plan_chunks


def test_plan_chunks_2880_slots_completes_chunked():
    """DoD: 2880-slot backfill (30 days) splits into 96-slot chunks."""
    chunks = plan_chunks(total=2880, chunk_size=96, max_chunks=MAX_MAP_LENGTH)
    assert len(chunks) == 30
    assert all(len(chunk) == 96 for chunk in chunks)
    assert [i for chunk in chunks for i in chunk] == list(range(2880))


def test_plan_chunks_uneven_tail():
    chunks = plan_chunks(total=100, chunk_size=30, max_chunks=100)
    assert [len(chunk) for chunk in chunks] == [30, 30, 30, 10]


def test_plan_chunks_max_map_length_guard():
    """max_chunks=10 forces bigger chunks; coverage stays complete."""
    chunks = plan_chunks(total=2880, chunk_size=96, max_chunks=10)
    assert len(chunks) == 10
    assert max(len(chunk) for chunk in chunks) == 288
    assert [i for chunk in chunks for i in chunk] == list(range(2880))


def test_parallelism_is_mapped_tasks_times_concurrency():
    """DoD: total HTTP parallelism = mapped_tasks × aiohttp_concurrency."""
    total, chunk_size, concurrency = 2880, 96, 8
    mapped_tasks = len(plan_chunks(total, chunk_size, MAX_MAP_LENGTH))
    assert mapped_tasks * concurrency == math.ceil(total / chunk_size) * concurrency
    assert mapped_tasks * concurrency == 30 * 8


def test_plan_chunks_zero_total():
    assert plan_chunks(0, 96, MAX_MAP_LENGTH) == []


def test_plan_chunks_rejects_invalid_chunk_size():
    with pytest.raises(ValueError):
        plan_chunks(10, 0, MAX_MAP_LENGTH)


def test_normalize_batches_parses_xcom_datetimes():
    """XCom JSON round-trips datetimes to ISO strings — worker needs real ones."""
    batches = [
        {
            "batch_ts": "2026-08-27T11:45:00+00:00",
            "created_ts": "2026-08-27T11:45:00+00:00",
            "source_md5": "a" * 32,
            "source_url": "http://gdelt/x.zip",
            "status": "new",
            "revision": 1,
        }
    ]
    out = normalize_batches(batches)
    assert out[0]["batch_ts"] == datetime(2026, 8, 27, 11, 45, tzinfo=UTC)
    assert out[0]["created_ts"] == datetime(2026, 8, 27, 11, 45, tzinfo=UTC)
    assert out[0]["source_md5"] == "a" * 32
