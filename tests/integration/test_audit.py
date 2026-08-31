"""Cross-batch duplicate audit (task 3.3 DoD): audit detects intentionally
injected duplicates — a GlobalEventID appearing in more than one batch's
staged Silver parquet.

Audit is post-silverize and threshold-based: rate = duplicate_geids /
total_rows vs ALLOWED_CROSS_BATCH_DUPLICATE_RATE (pinned 0.0 from the same
live-bronze measurement as task 3.2 — 40 batches / 42,213 rows, 0 dupes).

Pure DuckDB read over the staged tree; no MinIO or manifest involvement.
"""
from datetime import UTC, datetime

# Aug 10 is unused by every other test file (checked 2026-08-31).
A_S1 = datetime(2026, 8, 10, 0, 0, tzinfo=UTC)
A_S2 = datetime(2026, 8, 10, 0, 15, tzinfo=UTC)

ROW_A1 = "\t".join(
    [
        "111000011", "20250810", "202508", "2025", "2025.6164",
        "GOV", "GOVERNMENT", "USA", "", "", "", "", "GOV", "", "",
        "", "", "", "", "", "", "", "", "", "",
        "1", "010", "010", "01", "1", "3.5", "5", "2", "10", "1.5",
        "1", "Washington, District of Columbia, United States", "US", "USDC",
        "38.895", "-77.036", "531871",
        "1", "Washington, District of Columbia, United States", "US", "USDC",
        "38.895", "-77.036", "531871",
        "1", "Washington, District of Columbia, United States", "US", "USDC",
        "38.895", "-77.036", "531871",
        "20260810000000", "https://example.com/audit/1",
    ]
)
ROW_A2 = ROW_A1.replace("111000011", "111000012", 1)


def _stage_batch(work_dir, batch_ts, rows: list[str]):
    """Silverize rows and write the staged parquet tree for one batch."""
    from pipeline.silverize import silverize_batch

    tsv = work_dir / f"{batch_ts:%H%M%S}.tsv"
    tsv.write_text("\n".join(rows) + "\n")
    result = silverize_batch(tsv, batch_ts)
    stage = work_dir / "silver_stage" / f"{batch_ts:%Y%m%d%H%M%S}-deadbeef"
    result.df.write_parquet(stage, partition_by=["event_date"])
    return stage


def test_audit_passes_when_no_geid_spans_batches(tmp_path):
    from pipeline.audit import audit_cross_batch_duplicates

    _stage_batch(tmp_path, A_S1, [ROW_A1])
    _stage_batch(tmp_path, A_S2, [ROW_A2])
    report = audit_cross_batch_duplicates(tmp_path)
    assert report["passed"] is True
    assert report["total_rows"] == 2
    assert report["duplicate_geids"] == 0
    assert report["duplicate_rate"] == 0.0
    assert report["allowed_rate"] == 0.0


def test_audit_detects_injected_cross_batch_duplicate(tmp_path):
    from pipeline.audit import audit_cross_batch_duplicates

    # Same GlobalEventID in two different batches — the injected duplicate.
    _stage_batch(tmp_path, A_S1, [ROW_A1])
    _stage_batch(tmp_path, A_S2, [ROW_A1])
    report = audit_cross_batch_duplicates(tmp_path)
    assert report["passed"] is False
    assert report["total_rows"] == 2
    assert report["duplicate_geids"] == 1
    assert report["duplicate_rate"] == 0.5


def test_audit_single_batch_has_no_cross_batch_dups(tmp_path):
    from pipeline.audit import audit_cross_batch_duplicates

    # Duplicate rows WITHIN one batch are not cross-batch duplicates —
    # task 3.2 covers those; the audit only counts spans across batches.
    _stage_batch(tmp_path, A_S1, [ROW_A1, ROW_A1])
    report = audit_cross_batch_duplicates(tmp_path)
    assert report["passed"] is True
    assert report["duplicate_geids"] == 0
    assert report["total_rows"] == 2


def test_audit_empty_tree_passes(tmp_path):
    from pipeline.audit import audit_cross_batch_duplicates

    report = audit_cross_batch_duplicates(tmp_path)
    assert report["passed"] is True
    assert report["total_rows"] == 0
    assert report["duplicate_geids"] == 0
