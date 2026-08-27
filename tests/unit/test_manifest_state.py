"""Unit tests for pipeline.manifest — status transition matrix (spec rule 2).

State machine: gold_built → replacement_detected → reprocess_required →
downloaded → silverized → gold_built.
"""
import pytest
from pipeline.manifest import TRANSITIONS, is_valid_transition


@pytest.mark.parametrize(
    ("from_status", "to_status"),
    [
        # happy path
        ("new", "downloaded"),
        ("downloaded", "silverized"),
        ("silverized", "gold_built"),
        # replacement flow (spec rule 2)
        ("replacement_detected", "reprocess_required"),
        ("reprocess_required", "downloaded"),
        # error + retry
        ("new", "failed"),
        ("downloaded", "failed"),
        ("silverized", "failed"),
        ("failed", "new"),
        # permanently missing is terminal (grace window exhausted, spec rule 12)
        ("new", "permanently_missing"),
    ],
)
def test_legal_transitions(from_status, to_status):
    assert is_valid_transition(from_status, to_status)
    assert to_status in TRANSITIONS[from_status]


@pytest.mark.parametrize(
    ("from_status", "to_status"),
    [
        # skipping stages not allowed
        ("new", "silverized"),
        ("new", "gold_built"),
        ("downloaded", "gold_built"),
        # replacement only enters via md5-change discovery, never backwards
        ("new", "replacement_detected"),
        ("gold_built", "downloaded"),
        # terminal states
        ("permanently_missing", "downloaded"),
        ("gold_built", "failed"),
        # replacement_detected only advances to reprocess_required
        ("replacement_detected", "downloaded"),
    ],
)
def test_illegal_transitions(from_status, to_status):
    assert not is_valid_transition(from_status, to_status)
    assert to_status not in TRANSITIONS[from_status]
