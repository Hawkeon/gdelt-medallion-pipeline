# Schema Evolution Strategy

## The Problem

GDELT's event schema has changed between releases:

| GDELT Version | Columns | Notes |
|---------------|---------|-------|
| 1.0 | 26 | Initial release |
| 2.0 | 57 | Major schema change |
| 2.0 (updated) | 58 | Added `CAMEOCode` |
| 2.0 (current) | 61 | Current production schema |

Hardcoding `EXPECTED_COLS = 61` silently:
- Drops rows if GDELT adds columns (count > 61)
- Malforms rows if GDELT removes columns (count < 61)

Both cases produce silent data quality failures.

## Detection Strategy

The schema detector (`build/schemas/schema_detector.py`) uses **column-count fingerprinting**:

```python
# Read first data row (GDELT CSV has no header line)
first_row = "val1\tval2\tval3..."
column_count = first_row.count("\t") + 1

# Match against known schemas
schema_registry = {
    57: ("v2_57cols", GDELT_EVENTS_V2_57_SCHEMA),
    58: ("v2_58cols", GDELT_EVENTS_V2_58_SCHEMA),
    61: ("v2_61cols", GDELT_EVENTS_V2_SCHEMA),
}
```

## Fallback Behavior

```
known column count? → use matching schema
unknown column count? → log WARNING + use v2_61cols (most recent stable)
read failure? → log WARNING + use v2_61cols
```

## Schema Registry

```
build/schemas/
├── __init__.py              # exports detect_schema_version, get_schema_for_batch
├── gdelt_events.py           # GDELT_EVENTS_V2_SCHEMA (61 cols) — current stable
├── schema_detector.py        # column-count based detection logic
└── schema_versions.py        # all known schema versions by column count
```

## Integration Points

### silverize_batch()
```python
def silverize_batch(..., schema: StructType = None):
    if schema is None:
        schema = get_schema_for_batch(input_path, spark)
```

### ingest_silver.py
```bash
# Auto-detect (default)
spark-submit silver/ingest_silver.py

# Pin explicit schema version
spark-submit silver/ingest_silver.py --schema-version v2_58cols
```

## Operational Runbook

**When GDELT changes schema:**

1. Quarantine rate in `silver/gdelt/events_bad_records` spikes
2. Logs show: `"Unknown schema with N columns detected. Falling back to v2_61cols"`
3. Engineering reviews GDELT codebook update
4. Add new schema version to `schema_versions.py`
5. Update `schema_detector.py` registry
6. Re-process affected batches from Bronze

## Why Not Schema Registry Tools?

Options considered:
- **Lakehouse Schema Enforcement**: Too rigid — rejects entire batches on mismatch
- **Great Expectations**: Heavy dependency, overkill for column-count checks
- **Manual Version Pins**: Requires human intervention on every run

Column-count detection is lightweight, non-breaking, and gives clear operational signals (quarantine rate + warning log) when GDELT changes schema.
