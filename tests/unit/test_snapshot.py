"""Unit tests for pipeline.snapshot — masterfilelist line parsing + window filter."""
from datetime import UTC, datetime

import pytest
from pipeline.snapshot import filter_window, parse_line

NOW = datetime(2026, 8, 27, 12, 0, 0, tzinfo=UTC)


def test_parse_line_accepts_event_export():
    row = parse_line(
        "150383 297a16b493de7cf6ca809a7cc31d0b93 "
        "http://data.gdeltproject.org/gdeltv2/20150218230000.export.CSV.zip"
    )
    assert row is not None
    assert row.batch_ts == datetime(2015, 2, 18, 23, 0, 0, tzinfo=UTC)
    assert row.url == "http://data.gdeltproject.org/gdeltv2/20150218230000.export.CSV.zip"
    assert row.size == 150383
    assert row.md5 == "297a16b493de7cf6ca809a7cc31d0b93"


def test_parse_line_accepts_https_urls():
    row = parse_line(
        "123 abcdef0123456789abcdef0123456789 "
        "https://data.gdeltproject.org/gdeltv2/20260827110000.export.CSV.zip"
    )
    assert row is not None
    assert row.batch_ts == datetime(2026, 8, 27, 11, 0, 0, tzinfo=UTC)


@pytest.mark.parametrize(
    "line",
    [
        # mentions / gkg out of v1 scope
        "318084 bb27f78ba45f69a17ea6ed7755e9f8ff "
        "http://data.gdeltproject.org/gdeltv2/20150218230000.mentions.CSV.zip",
        "5522071 1e326583d5453c2af8a6a6d15c0bebcd "
        "http://data.gdeltproject.org/gdeltv2/20260827110000.gkg.csv.zip",
        # malformed
        "150383 http://data.gdeltproject.org/gdeltv2/20150218230000.export.CSV.zip",
        "not-a-masterfilelist-line",
        "",
    ],
)
def test_parse_line_returns_none_for_out_of_scope_or_malformed(line):
    assert parse_line(line) is None


def test_filter_window_keeps_recent_and_drops_old():
    rows = [
        parse_line(
            "1 aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa "
            "http://data.gdeltproject.org/gdeltv2/20260827110000.export.CSV.zip"
        ),
        parse_line(
            "1 bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb "
            "http://data.gdeltproject.org/gdeltv2/20260810110000.export.CSV.zip"
        ),
    ]
    kept = filter_window(rows, now=NOW, window_days=14)
    assert [r.batch_ts for r in kept] == [datetime(2026, 8, 27, 11, 0, 0, tzinfo=UTC)]


def test_filter_window_boundary_is_inclusive():
    # batch_ts == NOW - 14d exactly sits on the cutoff — must be kept.
    row = parse_line(
        "1 cccccccccccccccccccccccccccccccc "
        "http://data.gdeltproject.org/gdeltv2/20260813120000.export.CSV.zip"
    )
    assert filter_window([row], now=NOW, window_days=14) == [row]
