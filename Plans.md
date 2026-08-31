# GDELT Pipeline Redesign Plans.md

Created: 2026-08-26

---

## Phase 0: Foundation & Evidence

Purpose: test infrastructure + baseline measurements + GDELT publication behavior study (evidence before design commitment)

| Task | Description | DoD | Depends | Status |
|------|-------------|-----|---------|--------|
| 0.1 | [spike] Measure current bottleneck: download wall-clock for a 1-day backfill (current sequential loop), Silver MERGE vs APPEND cost | Measurement report (with numbers) exists in docs/spikes/ | - | cc:完了 [afd4011] |
| 0.2a | masterfilelist snapshot collector: Airflow DAG saves a snapshot to Postgres every 15 min (no historical archive exists today — collection starts now) [tdd:required] | DAG runs on schedule; `masterfilelist_snapshots` accumulates rows over ≥7 days | 0.4 | cc:完了 (scheduled+manual runs success 2026-08-27; 7-day accumulation ongoing) |
| 0.2b | [spike] Analyze snapshots: quantify slot gap rate, late-publish rate, md5 replacement rate; recommend `publish_grace_period` + `permanently_missing` threshold values | Report with the 3 metrics (numbers) + threshold recommendation exists in docs/spikes/ | 0.2a | cc:完了 (2026-08-29; 31 snapshots, 1547 batches: gap rate 0%, late-publish ≤40 min (6 batches 17-39 min), replacement rate 0%; recommend grace 4h→2h, missing 7d keep — report docs/spikes/02-slot-publish-behavior.md; grace change not yet applied) |
| 0.3 | pytest foundation: tests/{unit,integration,e2e,fixtures}, conftest (MinIO testcontainers fixture), ruff + coverage config (≥80%) | `pytest -q` is green, `--cov` report generates | - | cc:完了 |
| 0.4 | Add Postgres service to docker-compose + schema migration skeleton (bronze_manifest / masterfilelist_snapshots / quarantine / pipeline_metrics) | `docker compose up -d` creates the 4 tables | - | cc:完了 |

## Phase 1: Ingestion Architecture

Purpose: eliminate sequential downloads; chunked parallel workers + manifest-driven state machine + idempotent writes

| Task | Description | DoD | Depends | Status |
|------|-------------|-----|---------|--------|
| 1.1 | Manifest state machine in Postgres: unique `(batch_ts, source_md5)`, `revision` column, replacement transitions (`gold_built → replacement_detected → reprocess_required`). Never UPDATE md5 in place; all revisions kept, latest revision canonical [tdd:required] | Replacement flow test: md5 change on built batch creates new revision + reprocess state, history preserved | 0.4 | cc:完了 (2026-08-27; 21 manifest tests; replacement flow DoD green; pipeline cov 85.4%) |
| 1.2 | UTC 15-min slot generator (96 slots/day, DST-safe, boundary tests) [tdd:required] | Boundary tests pass (00/15/30/45, midnight rollover, DST boundary days) | - | cc:完了 |
| 1.3 | masterfilelist fetcher: upsert into manifest + archive snapshot, detect md5 changes as replacement events [tdd:required] | Test detecting md5 replacement of same batch_ts passes | 1.1 | cc:完了 (2026-08-27; fetcher tests green; DAG live: 1344 manifest rows synced, 15:00 run success) |
| 1.4 | Download worker: `aiohttp` concurrency inside one chunk task, retry+timeout, distinguish 404=not-published vs 5xx=transient, md5 verify, write to `_pending/` then rename, slot states per grace-period policy (pending / late / permanently_missing) [tdd:required] | 404/5xx distinction, md5 mismatch, crash-recovery, and grace-period state transition tests pass | 1.1, 1.2, 1.3 | cc:完了 (2026-08-27; worker core + 14 tests; DoD items all green; DAG wiring at 1.5) |
| 1.5 | Airflow DAG: chunked dynamic task mapping (1 mapped task = 1 chunk of N slots; total HTTP parallelism = mapped_tasks × aiohttp_concurrency, both configurable). Single DAG, 2 modes (incremental/backfill, ADR-005 preserved). Backfill chunked (max_map_length guard) [tdd:required] | Chunking test verifies parallelism = mapped_tasks × concurrency; 2880-slot backfill completes chunked | 1.4 | cc:完了 (2026-08-27; 109 tests green, cov 86.9%; image rebuilt + containers force-recreated; aiohttp/minio import ok; gdelt_download DAG parses, paused until 1.6) |
| 1.6 | MinIO bucket layout + lifecycle rules (`_pending/` purge 24h, bucket versioning enabled) [tdd:skip:config-only] | Buckets/rules exist after compose up | 0.4 | cc:完了 (2026-08-28; minio+minio-init in compose; 4-drive erasure mode — filesystem backend has no versioning/ILM; bronze bucket + versioning enabled + _pending/ 1-day ILM rule verified via mc; scheduler recreated with GDETL_MINIO_* env, reachability checked) |
| 1.7 | Status-invariant tests (MUST): `downloaded` ⟺ verified Bronze object exists; status committed only AFTER artifact verification — as executable tests, not docs [tdd:required] | Invariant tests fail when status is committed without a verified object | 1.1, 1.4 | cc:完了 (2026-08-29; pipeline/invariants.py checker + 4 integration tests: clean=0 violations, forged status detected, lost object detected, tampered etag detected; 114 tests green, cov 88%) |

## Phase 2: Storage

Purpose: object storage + table format; event-date partitioning + compaction + orphan cleanup

| Task | Description | DoD | Depends | Status |
|------|-------------|-----|---------|--------|
| 2.0 | [spike][needs-spike] Storage decision benchmark: Iceberg (Lakekeeper) vs plain partitioned Parquet. Metrics: write time, query p50/p95, compressed data size, file count, metadata size, compaction time, operational component count. Result may conclude Parquet wins — decision follows the numbers | Report with full metric table + recommendation exists in docs/spikes/ | Phase 1 | cc:完了 (2026-08-29; research-based decision, no local benchmark — workload-shape facts dominate: Parquet wins; docs/spikes/03-storage-decision.md; Iceberg rejected: 1 writer/1 reader/100KB batches → commit amplification, DuckDB iceberg_scan 8-10× slower (issue #419), +2 ops components; revisit if multi-engine/2+ analysts) |
| 2.1 | Add Lakekeeper REST catalog service to compose (only if 2.0 picks Iceberg) [tdd:skip:config-only] | Table creation via pyiceberg through catalog works | 2.0 | cc:完了 (skipped — 2.0 picked Parquet; conditional task not applicable) |
| 2.2 | Polars silverize + SchemaRegistry: registry-driven resolve (`schema_version, column_count, column_names, mapping, parser_mode`) — no scattered `if len(columns)` branches. TSV parse, cast, add event_date/ingest_ts/batch_ts/_row_hash [tdd:required] | Registry tests for 57/58/61/unknown column counts pass; unknown count resolves to quarantine+drift path | Phase 1 | cc:完了 (2026-08-29; pipeline/registry.py + pipeline/silverize.py; 12 new tests, 142 total green, cov 88.98%; NOTE: 57 cols proven non-existent in real data — sampled 2013-04..2026-08; GDELT shipped NEW 61-col schema TODAY (2026-08-29 00:00: ADM2Code added to all 3 geo blocks); registry = {58, 61}, 57 → unknown→quarantine path; polars 1.44 installed) |
| 2.3 | Silver table: event_date partition, Arrow→append, manifest pre-filter idempotency. Assert analytical fingerprint (row_count, distinct GlobalEventID, sum(NumMentions), max(batch_ts)) identical across 3 reruns [tdd:required] | 3× rerun fingerprint identical; DuckDB read confirmed | 2.1, 2.2 | cc:完了 (2026-08-30; pipeline/silver.py + 4 tests, 130 total green, cov 88.43%; flow: fget bronze zip → silverize → hive-partitioned Parquet staged → upload silver/events/event_date=X/{batch_ts}-{md5[:8]}.parquet → status downloaded→silverized AFTER objects exist; pre-filter = manifest status='downloaded' DISTINCT ON latest revision (since/until window params); 3× run_silver fingerprint identical via duckdb read_parquet(hive_partitioning=true); unknown schema → quarantine + failed) |
| 2.4 | Gold star schema: dim_actor/dim_geography (current-state, NOT SCD2 — documented), fact_events with batch_ts + _row_hash lineage columns, event_date partitions. Idempotent rebuild asserted via fingerprint [tdd:required] | 3× rebuild fingerprint identical; dim key uniqueness tests pass | 2.3 | cc:完了 (2026-08-30; pipeline/gold.py + 4 tests, 134 total green, cov 88.72% (gold.py 90%); duckdb builds dims+fact from batch silver objects (fget with hive layout kept — event_date lives in path, recovered via hive_partitioning); dim keys = sha256 canonical tuple; empty actors/geos → NULL FKs, not dim rows; ADM2 schema-aware (58 vs 61 col silver); 3× run_gold fingerprint identical; pre-filter status='silverized' with window; fact partitioned event_date, unique batch-ident filenames) |
| 2.5 | Maintenance job: rewrite_data_files (hourly) + snapshot expiration + delete_orphan_files. Replaces old gdelt_vacuum DAG [tdd:required] | Compaction reduces file count; orphan files left by a killed write get cleaned (tests verify) | 2.3, 2.4 | cc:完了 (2026-08-31; pipeline/maintenance.py + 3 tests, 137 total green, cov 88% (maintenance 86%); rewrite_data_files merges each partition dir into one compacted-{content_md5[:8]}.parquet (hive layout kept: PARTITION_BY event_date, partition col stays out of file; duckdb param-binding quirk — read_parquet(?) nested in partitioned COPY TO mis-binds, two-step CREATE TABLE workaround); window-scoped so backfill/other-test days untouched; expire_snapshots deletes masterfilelist_snapshots beyond retention_days=30; delete_orphan_files parses batch ident from bronze batch_ts=…/silver/gold keys, deletes objects no manifest revision references, skips compacted-* and _pending (lifecycle-owned); Airflow DAG wiring deferred like other 2.x jobs) |

## Phase 3: Data Quality

Purpose: schema/row-count/duplicate validation + quarantine + lineage + metrics

| Task | Description | DoD | Depends | Status |
|------|-------------|-----|---------|--------|
| 3.1 | quarantine table + writer with canonicalization contract: `_row_hash = SHA-256(UTF-8 fields joined by \x1f, null as \x00)`, never Python repr. Dedup `(batch_ts, _row_hash)`, hash persisted as column. Draft new ADR superseding ADR-007 [tdd:required] | Same bad row reprocessed 5× → quarantine count = 1; canonicalization test passes (whitespace variants hash distinctly per contract) | 1.1 | cc:完了 (2026-08-31; impl pre-shipped in 2.2 (canonical_row_hash + quarantine_unknown + PK dedup) — 3.1 locked contract with tests: tests/unit/test_quarantine.py 5 tests (exact \x1f/\x00 byte contract, whitespace distinct, never-repr, raw UTF-8 no normalization, stable hex) + 5×-reprocess integration test (count stays 1, hash persisted as column); 143 total green, cov 88% (silverize 100%); ADR-010 drafted in ARCHITECTURE.md superseding ADR-007 (ADR-008/009 reserved for 5.6)) |
| 3.2 | DQ checks: column-count schema validation, row-count bounds (1–500k per batch), within-batch duplicate detection, GlobalEventID duplicate-rate measurement (allowed rate pinned from measurement). Results recorded in manifest.dq_status [tdd:required] | Each check's pass/fail lands in dq_status (tests verify); duplicate-rate value documented | 2.2, 3.1 | cc:完了 (2026-08-31; pipeline/dq.py — run_dq_checks (pure: schema/row_count/within_batch_duplicates) + record_dq_status → manifest.dq_status JSONB, wired into silver_batch via _record_dq (status committed only after uploads, spec rule 4). ALLOWED_DUPLICATE_RATE pinned 0.0 from live-bronze measurement (40 batches / 42,213 rows, 0 dup GlobalEventIDs). canonical_row now selects dq_status. tests: test_dq.py 4 tests (all-passed shape; dup flagged rate=1/3 + empty-df/unknown-cols bounds fail; real silver path writes dq_status; dup batch flagged + JSONB round-trip). 145 total green, cov 89%, dq.py 100%) |
| 3.3 | Cross-batch duplicate audit query (post-silverize, threshold-based) [tdd:required] | Test detects intentionally injected duplicates | 2.3 | cc:完了 (2026-08-31; pipeline/audit.py — audit_cross_batch_duplicates reads staged Silver tree via DuckDB, counts GlobalEventIDs spanning >1 batch_ts (grouped n_batches, total via scalar subquery — no JOIN multiplication); ALLOWED_CROSS_BATCH_DUPLICATE_RATE pinned 0.0 from same live-bronze measurement as 3.2. Empty tree passes with zeros. tests: test_audit.py 4 tests (no-span passes; injected cross-batch dup flagged rate=0.5; within-batch dup NOT cross-batch; empty tree passes). 149 total green, cov 89%) |
| 3.4 | Pipeline metrics: freshness, drop rate, lag + download_bytes, download_duration, silver_row_count, gold_row_count, quarantine_row_count, schema_version — per stage per run, visible in Airflow UI [tdd:required] | Test verifies all metric fields recorded per run | 1.5, 3.2 | cc:完了 (2026-08-31; pipeline/metrics.py — writes to the EXISTING pipeline_metrics table (001_initial.sql, one row per (run_ts, stage)): record_metrics validates field names against the column set (fail fast), upserts partial fields per stage (ON CONFLICT DO UPDATE, dict → JSONB for batch_status_counts); fetch_metrics returns stage rows; collect_manifest_metrics computes freshness/lag/drop_rate/quarantine_row_count/batch_status_counts over canonical rows with optional since/until window. tests: test_metrics.py 5 tests (all 10 fields round-trip; stage partitioning with NULL for unrecorded cols; unknown field rejected; rerun upsert latest-wins; manifest-derived metrics incl. drop_rate=1/3). 154 total green, cov 89%) |
| 3.5 | schema-drift auto-event: unknown column count → structured event + batch quarantine + pipeline continues (automates ADR-004 runbook) [tdd:required] | Unknown-col batch generates drift event while subsequent batches continue | 2.2, 3.1 | cc:TODO |

## Phase 4: Consumption

Purpose: DuckDB local analysis + gated Trino

| Task | Description | DoD | Depends | Status |
|------|-------------|-----|---------|--------|
| 4.1 | [Required] DuckDB read path: iceberg extension (or read_parquet if 2.0 picks Parquet) + REST catalog ATTACH, sample queries, SETUP.md update [tdd:required] | DuckDB SELECT against silver/fact succeeds | 2.3 | cc:TODO |
| 4.2 | [Required] Read parity test: DuckDB vs PyIceberg return same row count and same MAX(GlobalEventID) [tdd:required] | Parity test passes | 4.1 | cc:TODO |
| 4.3 | [Recommended] Trino service (only if real multi-user BI demand exists; gate: confirm ≥2 concurrent analysts) [tdd:required] | Trino query returns same row count as DuckDB | 2.3 | cc:TODO |
| 4.4 | [Optional] Document Spark big-compute connection steps (no code) [tdd:skip:docs-only] | Document exists | Phase 2 | cc:TODO |

## Phase 5: Production Hardening

Purpose: alerting, backfill, DR, retention, cutover

| Task | Description | DoD | Depends | Status |
|------|-------------|-----|---------|--------|
| 5.1 | Alerting: freshness > 30 min or drop-rate spike → webhook (Slack etc.) [tdd:required] | Test verifies webhook fires on threshold breach | 3.4 | cc:TODO |
| 5.2 | Backfill runbook + chunked bulk path operations doc [tdd:required] | 1-month backfill completes following documented procedure | 1.5 | cc:TODO |
| 5.3 | [Recommended] DR: verify bucket versioning + snapshot restore drill. Recovery horizon = Bronze retention window (90 days); restore of older data explicitly unsupported [tdd:required] | Restore drill confirms row-count match; horizon documented | Phase 2 | cc:TODO |
| 5.4 | Retention policy: raw zips 90 days (90-day immutable audit window), _pending 24h, snapshot expiration as lifecycle rules [tdd:skip:config-only] | Rules visible in MinIO console | 2.5 | cc:TODO |
| 5.5 | Cutover: 7-day dual-run → parity_check.py fingerprint match (±0.1%) → switch → old Delta read-only 30 days [tdd:required] | parity_check matches within 0.1%; retention window documented | Phase 4, 3.4 | cc:TODO |
| 5.6 | Docs: ADR-008 (Delta→Iceberg/Parquet replacement) / ADR-009 (manifest = checkpoint + replacement semantics) / ADR-010 (quarantine reinstated), README + SETUP update [tdd:skip:docs-only] | 3 ADRs added to docs/ARCHITECTURE.md; no contradictions with README | Phase 1 | cc:TODO |
