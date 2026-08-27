"""Unit tests for build.utils.parsing — batch id extraction / formatting."""
from datetime import datetime

import pytest
from build.utils.parsing import parse_batch_id_from_url, timestamp_to_batch_id


def test_parse_batch_id_from_standard_gdelt_url():
    url = "http://data.gdeltproject.org/gdeltv2/20150218230000.export.CSV.zip"
    assert parse_batch_id_from_url(url) == "20150218230000"


def test_parse_batch_id_returns_none_when_no_14_digit_run():
    assert parse_batch_id_from_url("http://example.com/not-a-batch.CSV.zip") is None


def test_parse_batch_id_handles_https_and_query_params():
    url = "https://data.gdeltproject.org/gdeltv2/20150218231500.export.CSV.zip?x=1"
    assert parse_batch_id_from_url(url) == "20150218231500"


@pytest.mark.parametrize(
    ("dt", "expected"),
    [
        (datetime(2026, 1, 1, 0, 0, 0), "20260101000000"),
        (datetime(2026, 12, 31, 23, 59, 59), "20261231235959"),
    ],
)
def test_timestamp_to_batch_id_formats_14_digits(dt, expected):
    assert timestamp_to_batch_id(dt) == expected
