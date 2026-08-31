# Architecture Decision Records

## ADR-001: Medallion (Bronze / Silver / Gold)

**Status:** Accepted

**Context:** GDELT ships raw CSV every 15 min, no schema enforcement. Downstream needs clean typed data.

**Decision:** Three-layer pattern.

- **Bronze** — raw downloads, written once, never mutated. Audit trail.
- **Silver** — typed Delta, deduped by `GlobalEventID`. Schema enforced at write.
- **Gold** — star schema (`fact_events`, `dim_actor`, `dim_geography`). BI-shaped.

**Consequences:**
- Each layer reprocessable from one below.
- Schema enforcement lives at Bronze → Silver boundary.
- Gold has zero GDELT coupling.

---

## ADR-002: Delta Lake for All Tables

**Status:** Accepted

**Context:** Need ACID upserts (dedup by event ID), time-travel for reprocessing, schema enforce without dropping rows.

**Decision:** Delta 3.2 for manifest, silver events, gold dims/facts.

- `MERGE` for idempotent upserts
- `OPTIMIZE` Z-order on `batch_ts` and join keys
- `VACUUM` weekly via maintenance DAG
- `_metadata.file_path` for lineage

**Consequences:**
- One storage format end-to-end. Query from Spark, DuckDB, Athena.
- Partitioned by `batch_ts` → time-range scans are cheap.
- Schema evolve at Silver via column-count detection (see ADR-004).

---

## ADR-003: Single SparkSession per Job (no Python threads)

**Status:** Accepted (supersedes prior threadpool design)

**Context:** Previous design spun N SparkSessions via `ThreadPoolExecutor` — one per worker thread. Caused JVM heap contention, silent OOMs, nondeterministic failures.

**Decision:** One `SparkSession` per `spark-submit`. Parallelism via Spark partitions (`spark.sql.shuffle.partitions`, `spark.executor.cores`), not Python threads.

```python
# Bronze
spark.read.text(csv_path).repartition(N)

# Silver
spark.read.format("delta").load(bronze_path).repartition(N, "batch_ts")
```

CLI flag `--parallelism` maps to partition count, not thread count.

**Consequences:**
- Predictable memory. One JVM.
- Failures fail loud, not per-thread.
- Throughput drops slightly on I/O-bound downloads — acceptable trade for stability. For CPU-heavy joins, Spark's own DAG scheduler handles it.

---

## ADR-004: Schema Evolution via Column-Count Fingerprint

**Status:** Accepted

**Context:** GDELT schema has changed 26 → 57 → 58 → 61 columns. Hardcoding `EXPECTED_COLS=61` silently drops/malforms rows on change.

**Decision:** `build/schemas/schema_detector.py`:
1. Read first row of bronze CSV.
2. Count tabs → column count.
3. Match registry `{57: v2_57, 58: v2_58, 61: v2_61}`.
4. Unknown count → log warning, use v2_61 (current stable), bad rows drop + count logged.

**Operational signal:** sudden spike in dropped-row count = GDELT released new schema. Investigate, add version to registry, replay from Bronze.

**Automation (task 3.5, 2026-08-31):** the runbook is now automatic — an
unknown column count writes one `schema_drift_events` row (batch_ts,
column_count, known_counts, reason), quarantines the batch, and the
pipeline continues (spec rule 7). No guessing-schema fallback.

**Consequences:**
- Pipeline never breaks on schema change — degrades.
- Dropped rows are logged with reason, not silently swallowed.
- Pinned schema available via `--schema-version v2_58`.

---

## ADR-005: One Parameterized DAG

**Status:** Accepted (supersedes dual incremental + backfill DAGs)

**Context:** Two near-identical DAGs. Same tasks, different params. Code duplication, drift risk.

**Decision:** Single `gdelt_pipeline` DAG with `start_date`, `end_date`, `mode` (incremental/backfill) params.

- `mode=incremental`, no dates → resume from checkpoint, run forever on 15-min schedule.
- `mode=backfill`, dates set → bounded run, no schedule.

**Consequences:**
- One DAG file. One source of truth.
- Backfill = `airflow dags trigger gdelt_pipeline --conf '{"mode":"backfill","start_date":"20260101","end_date":"20260131"}'`

---

## ADR-006: SQLite for Dev, Postgres for Prod

**Status:** Accepted

**Context:** Airflow's `airflow.db` (SQLite) works for single-scheduler dev. Prod needs Postgres for multi-scheduler HA.

**Decision:** Compose ships with SQLite by default. `.env` flag `AIRFLOW_DB=postgres` switches to Postgres service.

**Consequences:**
- Dev: zero config, one container.
- Prod: set `AIRFLOW_DB=postgres` + creds. Schema migration automatic on first run.

---

## ADR-007: No Quarantine Table

**Status:** Superseded by ADR-010 (quarantine reinstated, 2026-08-31)

**Context:** Quarantine table added ops surface (separate path, separate cleanup, separate monitoring) for a problem that logging + counts solve.

**Decision:** Bad rows dropped at Silver with structured log:
```python
log.warning("dropped_row", reason="bad_column_count", expected=61, got=58, batch_ts=...)
```
Counter exposed via Spark metrics + Airflow log scrape.

**Consequences:**
- One less path to maintain.
- Operational signal intact (drop rate spike = schema change).
- Full row data not preserved — Bronze layer is the audit trail if reprocess needed.

---

## ADR-010: Quarantine Reinstated (Canonical Row Hash)

**Status:** Accepted (2026-08-31; supersedes ADR-007; ADR-008/ADR-009 reserved for Phase 5.6)

**Context:** ADR-007 dropped the quarantine table to cut ops surface. The v2 redesign
reintroduced schema-drift batches (unknown column count — e.g. GDELT's 2026-08-29
61-column schema change) that must be preserved row-for-row: an unknown schema is a
forward-looking drift signal, and the rows are the evidence. A structured log alone
cannot carry raw rows or dedup across reprocessing runs.

**Decision:** Reintroduce the `quarantine` table with a canonicalization contract
(spec rule 10):

- `_row_hash = SHA-256` over raw field values, UTF-8, fields joined by `\x1f`
  (unit separator), empty field as `\x00` — never Python object repr.
- Hash computed on the RAW TSV row, before any parsing or casting; persisted as a column.
- Dedup key `(batch_ts, _row_hash)` (primary key) — reprocessing the same bad batch
  any number of times inserts the row exactly once (`ON CONFLICT DO NOTHING`).
- Lineage: `batch_ts` + `_row_hash` carried into Silver and Gold `fact_events`
  (spec rule 11) so every quarantined row stays traceable to its Bronze batch.

**Consequences:**

- Ops surface returns: `quarantine` rows feed the drift event + drop-rate metric
  (Phase 3.2/3.4); row volume is bounded by drift events, not steady-state load.
- Raw row evidence preserved — Bronze alone no longer has to serve as the only
  audit trail for rejected rows.
- Canonicalization makes the hash stable across retries, hosts, and Python
  versions: no repr, no locale, no normalization. Whitespace and decomposed-vs-
  composed Unicode variants hash distinctly (byte contract).
