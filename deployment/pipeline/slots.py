"""UTC 15-min slot generation (task 1.2).

GDELT publishes one batch per 15-min slot; the slot timestamp IS the batch id
(YYYYMMDDHHMMSS, seconds=00, 96 slots/day). All arithmetic is in UTC — DST is
irrelevant by construction, which is what "DST-safe" means here.
"""
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta

SLOT_MINUTES = 15
SLOTS_PER_DAY = 24 * 60 // SLOT_MINUTES  # 96


def generate_slots(start: date, end: date) -> list[datetime]:
    """All slot timestamps for the inclusive date range [start, end]."""
    if start > end:
        raise ValueError(f"start {start} is after end {end}")
    slots = []
    day = start
    while day <= end:
        midnight = datetime.combine(day, time.min, tzinfo=UTC)
        slots.extend(
            midnight + timedelta(minutes=SLOT_MINUTES * i)
            for i in range(SLOTS_PER_DAY)
        )
        day += timedelta(days=1)
    return slots


@dataclass(frozen=True)
class SlotWindow:
    """Slot range plus a `now` cutoff: which slots are claimable.

    A slot becomes claimable at its own start time (the file for slot 11:00 is
    published at/after 11:00). Boundary inclusive: at 11:15:00 exactly the
    11:15 slot is claimable — the downloader treats a missing file as
    pending, not as a skipped slot.
    """

    start: date
    end: date
    now: datetime

    def last_claimable_slot(self) -> datetime | None:
        """Latest slot whose start time is <= now, or None."""
        if self.now < datetime.combine(self.start, time.min, tzinfo=UTC):
            return None
        end_midnight = datetime.combine(self.end, time.min, tzinfo=UTC)
        elapsed_minutes = int((self.now - end_midnight).total_seconds() // 60)
        slots_elapsed = max(0, elapsed_minutes // SLOT_MINUTES)
        last = end_midnight + timedelta(minutes=SLOT_MINUTES * slots_elapsed)
        last_slot_of_day = end_midnight + timedelta(minutes=23 * 60 + 45)
        return min(last, last_slot_of_day)
