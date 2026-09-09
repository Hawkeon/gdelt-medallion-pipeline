# Schema Evolution

## Problem

GDELT schema has changed:

| Version | Cols | Note |
|---------|------|------|
| 1.0 | 26 | initial |
| 2.0 | 57 | major rewrite |
| 2.0 | 58 | added `CAMEOCode` |
| 2.0 | 61 | current (ADM2Code added to all 3 geo blocks — live files were already 61-col on 2026-08-13; the 2026-08-29 launch date in the original spike was wrong, boundary date unknown) |

Hardcoding a column count:
- Drops rows if GDELT adds cols
- Malforms rows if GDELT removes cols

Both = silent data quality failure.

## Detection

The v2 pipeline fingerprints by tab count on the raw TSV row:

- registry `pipeline/registry.py`: `{58: v2_58cols, 61: v2_61cols}` — each entry a 58/61-column field spec.
- Column count = tab count + 1 (GDELT TSV has no header).
- Rows not matching the batch's detected count are bad rows → quarantine (canonical `_row_hash`, spec rule 10).

## Handling unknown counts (automatic since task 3.5)

An unknown column count no longer guesses a schema. `silverize`:

1. Quarantines the whole batch (row-for-row, `ON CONFLICT DO NOTHING` — reprocessing safe).
2. Writes one `schema_drift_events` row `(batch_ts, column_count, known_counts, reason)`.
3. Marks the manifest batch `failed` and the pipeline continues — next cycle does not touch it again until re-registered.

The batch stays replayable: add the new count to `REGISTRY` in
`pipeline/registry.py`, then re-run the stage.

## Registry

```
pipeline/registry.py     # REGISTRY: {58: v2_58cols, 61: v2_61cols}
```

## Column-type drift within one schema (fixed 2026-09-07)

Same column count, different Parquet types: pre-fix, untyped-override
columns were inferred per batch by polars, so an all-numeric ADM2Code
batch wrote Int64 Parquet and an alphanumeric one VARCHAR. Mixed types
inside one `event_date` partition broke every whole-tree duckdb read
(first-file schema wins; `'MI163'` → BIGINT cast failure — hit live in
compaction, 2026-09-07).

Fixed two ways:
1. `registry.py` now types EVERY column (`_spec` mapping = numerics as
   declared, everything else `Utf8`) — new Silver files are uniform.
2. Every multi-file duckdb read (`gold`, `query`, `audit`, `silver`,
   `maintenance`) reads with `union_by_name=true` — legacy mixed files
   merge (string wins) instead of casting.

Legacy mixed files already in MinIO are handled by (2); no rewrite needed.

## Operational signal

`schema_drift_events` rows + the drop/quarantine metrics in
`pipeline_metrics` (task 3.4) fire when GDELT releases a new schema:

1. `pipeline_metrics` shows a quarantine/drift spike.
2. Check [GDELT codebook](https://www.gdeltproject.org/data.html#docs) for the change.
3. Add the new spec to `pipeline/registry.py`.
4. Re-register affected batches (new md5 → new revision) and re-run download → silverize → gold.

## Why not external schema registry?

| Option | Verdict |
|--------|---------|
| Strict whole-batch rejection | drops good rows on any mismatch — too brittle |
| Great Expectations | heavy dep, overkill for col-count check |
| Glue / Unity Catalog | not in stack; adds infra for one check |

Column-count fingerprint is local, fast, fails loud, and gives an ops signal
(drift event + quarantine) — with the full raw rows preserved as evidence.
