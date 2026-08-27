"""Unit tests for pipeline.fetcher — row classification (task 1.3)."""
import pytest
from pipeline.fetcher import classify


def test_classify_register_when_no_canonical_row():
    assert classify(None, md5="a" * 32) == "register"


def test_classify_unchanged_when_md5_matches():
    canonical = {"source_md5": "a" * 32, "revision": 1, "status": "new"}
    assert classify(canonical, md5="a" * 32) == "unchanged"


def test_classify_replace_when_md5_differs():
    canonical = {"source_md5": "a" * 32, "revision": 1, "status": "gold_built"}
    assert classify(canonical, md5="b" * 32) == "replace"


@pytest.mark.parametrize("status", ["new", "downloaded", "silverized", "gold_built"])
def test_classify_replace_regardless_of_status(status):
    """Replacement is a first-class event for ANY existing revision (rule 2)."""
    canonical = {"source_md5": "a" * 32, "revision": 1, "status": status}
    assert classify(canonical, md5="b" * 32) == "replace"
