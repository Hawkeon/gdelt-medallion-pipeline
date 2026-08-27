# Schema Evolution

## Problem

GDELT schema has changed:

| Version | Cols | Note |
|---------|------|------|
| 1.0 | 26 | initial |
| 2.0 | 57 | major rewrite |
| 2.0 | 58 | added `CAMEOCode` |
| 2.0 | 61 | current |

Hardcoded `EXPECTED_COLS=61`:
- Drops rows if GDELT adds cols
- Malforms rows if GDELT removes cols

Both = silent data quality failure.

## Detection

`build/schemas/schema_detector.py` fingerprints by tab count:

```python
first_row = spark.read.text(path).first()[0]
col_count = first_row.count("\t") + 1

registry = {57: v2_57, 58: v2_58, 61: v2_61}
schema = registry.get(col_count, v2_61)  # default to current stable
```

Fallback to v2_61 if unknown. Drops rows with mismatched count, logs count + batch_ts.

## Registry

```
build/schemas/
├── __init__.py
├── gdelt_events.py        # current 61-col StructType
├── schema_versions.py     # all known versions by col count
└── schema_detector.py     # fingerprint + match
```

## Pinning

```bash
# auto (default)
spark-submit silver/ingest_silver.py

# explicit
spark-submit silver/ingest_silver.py --schema-version v2_58cols
```

## Runbook: GDELT releases new schema

1. Drop rate spikes in Airflow logs.
2. `WARN: unknown_schema_cols=N` appears.
3. Check [GDELT codebook](https://www.gdeltproject.org/data.html#docs) for change.
4. Add new StructType to `gdelt_events.py`.
5. Register col count in `schema_versions.py`.
6. Replay affected batches: `make backfill START=<date> END=<date>`.

## Why not external schema registry?

| Option | Verdict |
|--------|---------|
| Delta schema enforcement | rejects whole batch on mismatch — too brittle |
| Great Expectations | heavy dep, overkill for col-count check |
| Glue / Unity Catalog | not in stack; adds infra for one check |

Col-count fingerprint is local, fast, fails loud, gives ops signal (drop rate spike).
