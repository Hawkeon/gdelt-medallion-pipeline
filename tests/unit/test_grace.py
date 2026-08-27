"""Unit tests for pipeline.grace — slot grace-period policy (spec rule 12).

age < publish_grace_period -> pending
publish_grace_period <= age < permanently_missing -> late
age >= permanently_missing  -> permanently_missing
"""
import pytest
from pipeline.grace import classify_age

GRACE = 4 * 3600  # 4 h
HARD = 7 * 24 * 3600  # 7 d


@pytest.mark.parametrize("age", [0, 1, GRACE - 1])
def test_pending_before_grace(age):
    assert classify_age(age, GRACE, HARD) == "pending"


@pytest.mark.parametrize("age", [GRACE, GRACE + 1, HARD - 1])
def test_late_between_grace_and_hard_threshold(age):
    assert classify_age(age, GRACE, HARD) == "late"


@pytest.mark.parametrize("age", [HARD, HARD + 1, HARD * 10])
def test_permanently_missing_at_or_past_hard_threshold(age):
    assert classify_age(age, GRACE, HARD) == "permanently_missing"
