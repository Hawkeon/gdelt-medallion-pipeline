"""Unit tests for pipeline.slots — UTC 15-min slot generator (task 1.2).

GDELT publishes one batch per 15-min slot; slot timestamps are the batch ids
(YYYYMMDDHHMMSS with seconds=00). UTC has no DST — "DST-safe" means slot marks
stay uniform across any wall-clock date, including local DST transition days.
"""
from datetime import UTC, date, datetime

import pytest
from pipeline.slots import SlotWindow, generate_slots


def test_single_day_has_96_slots():
    slots = generate_slots(date(2026, 1, 1), date(2026, 1, 1))
    assert len(slots) == 96


def test_slot_marks_are_00_15_30_45():
    slots = generate_slots(date(2026, 1, 1), date(2026, 1, 1))
    minutes = [s.minute for s in slots]
    assert set(minutes) == {0, 15, 30, 45}
    assert slots[0] == datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    assert slots[1] == datetime(2026, 1, 1, 0, 15, tzinfo=UTC)
    assert slots[-1] == datetime(2026, 1, 1, 23, 45, tzinfo=UTC)


def test_all_slots_are_utc_and_seconds_zero():
    slots = generate_slots(date(2026, 1, 1), date(2026, 1, 1))
    assert all(s.tzinfo == UTC and s.second == 0 for s in slots)


def test_midnight_rollover_two_days():
    slots = generate_slots(date(2026, 1, 1), date(2026, 1, 2))
    assert len(slots) == 192
    assert slots[0] == datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    assert slots[95] == datetime(2026, 1, 1, 23, 45, tzinfo=UTC)
    assert slots[96] == datetime(2026, 1, 2, 0, 0, tzinfo=UTC)
    assert slots[-1] == datetime(2026, 1, 2, 23, 45, tzinfo=UTC)


def test_leap_day_yields_96_slots():
    slots = generate_slots(date(2024, 2, 29), date(2024, 2, 29))
    assert len(slots) == 96
    assert slots[-1] == datetime(2024, 2, 29, 23, 45, tzinfo=UTC)


def test_dst_transition_day_slots_unchanged():
    """2026-03-08 is the US spring-forward day; UTC slot marks must not shift."""
    slots = generate_slots(date(2026, 3, 8), date(2026, 3, 8))
    assert len(slots) == 96
    assert [s.minute for s in slots[:4]] == [0, 15, 30, 45]


def test_start_after_end_raises_value_error():
    with pytest.raises(ValueError):
        generate_slots(date(2026, 1, 2), date(2026, 1, 1))


@pytest.mark.parametrize(
    ("now", "expected_last"),
    [
        # 11:07 — slot 11:00 started (file may be published), 11:15 not yet
        (datetime(2026, 8, 27, 11, 7, 30, tzinfo=UTC),
         datetime(2026, 8, 27, 11, 0, tzinfo=UTC)),
        # 11:15:00 exactly — 11:15 slot just opened; boundary is inclusive
        (datetime(2026, 8, 27, 11, 15, 0, tzinfo=UTC),
         datetime(2026, 8, 27, 11, 15, tzinfo=UTC)),
        # 11:15:01 — same as boundary
        (datetime(2026, 8, 27, 11, 15, 1, tzinfo=UTC),
         datetime(2026, 8, 27, 11, 15, tzinfo=UTC)),
        # 00:10 — slot 00:00 claimable
        (datetime(2026, 8, 27, 0, 10, 0, tzinfo=UTC),
         datetime(2026, 8, 27, 0, 0, tzinfo=UTC)),
        # now before start day — nothing claimable
        (datetime(2026, 8, 26, 23, 59, 59, tzinfo=UTC), None),
    ],
)
def test_last_claimable_slot_window(now, expected_last):
    day = date(2026, 8, 27)
    window = SlotWindow(day, day, now=now)
    last = window.last_claimable_slot()
    assert last == expected_last
