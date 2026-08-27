"""Unit tests for pipeline.downloader — pure helpers (task 1.4)."""
import hashlib
from datetime import UTC, datetime

import pytest
from pipeline.downloader import bronze_key, classify_response, verify_md5


@pytest.mark.parametrize("status", [200, 201, 301])
def test_ok_statuses(status):
    assert classify_response(status) == "ok"


def test_404_is_not_published():
    assert classify_response(404) == "not_published"


@pytest.mark.parametrize("status", [408, 429, 500, 502, 503, 504])
def test_transient_statuses(status):
    assert classify_response(status) == "transient"


@pytest.mark.parametrize("status", [400, 401, 403])
def test_other_4xx_not_treated_as_transient(status):
    # only 404 has special meaning; other client errors are ok to surface
    assert classify_response(status) == "ok"


def test_verify_md5_matches(tmp_path):
    body = b"fake zip bytes"
    path = tmp_path / "batch.zip"
    path.write_bytes(body)
    assert verify_md5(str(path), hashlib.md5(body).hexdigest())


def test_verify_md5_mismatch(tmp_path):
    path = tmp_path / "batch.zip"
    path.write_bytes(b"fake zip bytes")
    assert not verify_md5(str(path), "0" * 32)


def test_verify_md5_missing_file(tmp_path):
    assert not verify_md5(str(tmp_path / "nope.zip"), "0" * 32)


def test_bronze_key_is_content_addressed():
    ts = datetime(2026, 8, 27, 11, 45, tzinfo=UTC)
    key = bronze_key(ts, "ab" * 16)
    assert key == (
        "batch_ts=20260827114500/"
        "abababababababababababababababab/"
        "20260827114500.export.CSV.zip"
    )
