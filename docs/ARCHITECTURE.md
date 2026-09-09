# Architecture Decision Records

## ADR-001: Medallion (Bronze / Silver / Gold)

**Status:** Accepted (layers unchanged in v2; storage per ADR-002 supersession below)

**Context:** GDELT ships raw CSV every 15 min, no schema enforcement. Downstream needs clean typed data.

**Decision:** Three-layer pattern.

- **Bronze** — raw downloads, written once, never mutated. Audit trail.
- **Silver** — typed, deduped rows; schema enforced at write (v2: Parquet + row hashes — spec.md).
- **Gold** — star schema (`fact_events`, `dim_actor`, `dim_geography`). BI-shaped.

**Consequences:**
- Each layer reprocessable from one below.
- Schema enforcement lives at Bronze → Silver boundary.
- Gold has zero GDELT coupling.

---

## ADR-002: Delta Lake for All Tables

**Status:** Superseded (2026-09-07, v1 purge). v2 stores Parquet trees in
MinIO: content-addressed Bronze zips, hive-partitioned Silver/Gold Parquet;
Postgres holds the manifest (not Delta). Reprocessing safety comes from
manifest status pre-filters + content-identical overwrites instead of
Delta MERGE/time-travel — see spec.md (tasks 1.1–2.4).

**Context:** (historical, v1) Needed ACID upserts (dedup by event ID), time-travel for reprocessing, schema enforce without dropping rows.

**Decision (v1):** Delta 3.2 for manifest, silver events, gold dims/facts. [record of the retired design]

---

## ADR-003: Single SparkSession per Job (no Python threads)

**Status:** Superseded (2026-09-07, v1 purge). v2 pipeline is pure Python
(Polars/DuckDB/psycopg) — no SparkSession, no JVM. Parallelism is bounded
by `DownloadConfig.concurrency`; idempotency comes from the manifest state
machine, not executors.

**Context:** (historical, v1) Previous design spun N SparkSessions via `ThreadPoolExecutor` — one per worker thread. Caused JVM heap contention, silent OOMs, nondeterministic failures.

**Decision (v1):** One `SparkSession` per `spark-submit`; parallelism via
Spark partitions, not Python threads. [record of the retired design]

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

**Status:** Superseded (2026-09-07, v1 purge). The parameterized v1
`gdelt_pipeline` DAG is gone. v2 Airflow runs two DAGs
(`gdelt_snapshot_dag` collector, `gdelt_download_dag` chunked download)
over `pipeline/`; silverize/gold/maintenance run as manual stage calls,
so no backfill DAG exists (backfill = windowed stage reruns).

**Context:** (historical, v1) Two near-identical DAGs. Same tasks, different params. Code duplication, drift risk. [record of the retired design]

---

## ADR-006: SQLite for Dev, Postgres for Prod

**Status:** Superseded (2026-09-07). v2 Postgres is the pipeline state DB
(bronze_manifest et al.) and the Airflow metastore in the same compose —
no SQLite dev mode.

**Context:** (historical, v1) Airflow's `airflow.db` (SQLite) works for single-scheduler dev. Prod needs Postgres for multi-scheduler HA. [record of the retired design]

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

## ADR-008: Plain Partitioned Parquet for Silver/Gold (no Iceberg)

**Status:** Accepted (decision 2026-08-29, spike 2.0; recorded 2026-09-07 —
the Delta→replacement ADR scheduled for Phase 5.6)

**Context:** ADR-002's Delta Lake choice died with the v1 purge. The v2
redesign's storage spike (Plans 2.0, docs/spikes/03-storage-decision.md)
compared Iceberg (Lakekeeper REST catalog) against plain partitioned
Parquet for Silver/Gold. Workload facts decided it: one writer, one reader
(DuckDB), ~100 KB batches — Iceberg's multi-writer ACID is unused, commit
amplification is real (3–4 metadata file writes per commit), DuckDB's
`iceberg_scan()` scans single-threaded (8–10× slower than `read_parquet`,
open issue duckdb-iceberg#419), and Lakekeeper adds +2 operational
components for zero consumers.

**Decision:** Silver/Gold are plain hive-partitioned Parquet trees on
MinIO — no table-format metadata, no catalog service. Silver objects under
`silver/events/event_date=X/{batch_ts}-{md5[:8]}.parquet`; Gold facts under
`gold/fact_events/event_date=X/`, dims at fixed current-state keys
(`gold/dim_actor/current.parquet`, `gold/dim_geography/current.parquet`).
The Parquet files carry no partition column — the `event_date=X` path
segment is the partition, and reads use `hive_partitioning=true` (DuckDB).

**Consequences:**

- Reprocessing safety comes from the manifest pre-filters (ADR-009) +
  content-identical overwrites, not a transaction log.
- File-count hygiene is a maintenance job (2.5 `rewrite_data_files`), not
  a metadata maintenance chain.
- Spec rule 4 wording is object-existence-based, not commit-based:
  `silverized` ⟺ the batch's Silver objects exist.
- ADR-002's "Delta for all tables" is fully superseded; spike 2.0 report
  is the evidence-of-record. Revisit Iceberg only if the Trino gate
  (≥2 concurrent analysts) is ever met.

---

## ADR-009: Manifest = Checkpoint (Postgres, not table metadata)

**Status:** Accepted (effective from the v2 build start 2026-08-27;
recorded 2026-09-07 — the manifest-semantics ADR scheduled for Phase 5.6)

**Context:** In v1, pipeline state lived in a Delta table with time-travel.
In v2, ADR-008 removed the table format that carried state, and the v2
pipeline needed a single state-advancement surface for downloads,
replacement handling, and stage pre-filters (spec rules 2–4).

**Decision:** `bronze_manifest` in Postgres is the checkpoint:

- Unique key `(batch_ts, source_md5)`; every replacement inserts a new
  revision row (md5 never UPDATE-ed in place), latest revision per
  batch_ts is canonical. `gold_built → replacement_detected →
  reprocess_required` is a first-class event, not an in-place edit.
- All status changes go through `transition_status`, which enforces the
  TRANSITIONS matrix (manifest.py); an illegal edge raises, never skips.
- Spec rule 4 holds as an executable contract: status is committed only
  AFTER the artifact exists/verifies (downloaded ⟺ verified Bronze object;
  silverized ⟺ Silver objects exist; gold_built ⟺ Gold transaction done),
  and task 1.7's `pipeline/invariants.py` checks it continuously.
- Stage idempotency = manifest status pre-filters (`select_due_batches`,
  status='downloaded'/'silverized' windowed selection) — re-running a
  stage over an already-advanced window is a no-op.

**Consequences:**

- No separate checkpoint files anywhere; the manifest is the single source
  of truth, queryable in the same Postgres as the Airflow metastore.
- Replacement history is preserved forever, bounded by retention (90-day
  Bronze window, spec rule 15) — reprocessing replays from Bronze.
- DQ results ride on the manifest row (`dq_status` JSONB), metrics derive
  from canonical rows, and alerting (task 5.1) reads the same canonical
  CTE — one state surface, one semantic.

---

## ADR-010: Quarantine Reinstated (Canonical Row Hash)

**Status:** Accepted (2026-08-31; supersedes ADR-007; ADR-008/ADR-009 recorded 2026-09-07, Phase 5.6)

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
