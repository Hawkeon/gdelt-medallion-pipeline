"""Slot grace-period policy (spec rule 12).

Slot states are derived from manifest row age — not stored:
- age < publish_grace_period -> pending
- publish_grace_period <= age < permanently_missing -> late
- age >= permanently_missing -> permanently_missing (terminal; retry
  window exhausted, not "file provably absent")

Exact threshold values come from spike 0.2b (snapshot analysis still
accumulating); defaults here are placeholders.
"""


def classify_age(
    age_seconds: float, publish_grace_s: int, permanently_missing_s: int
) -> str:
    """Classify a slot by how long its batch has been known."""
    if age_seconds >= permanently_missing_s:
        return "permanently_missing"
    if age_seconds >= publish_grace_s:
        return "late"
    return "pending"
