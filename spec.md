# GDELT Pipeline — Product Spec (v2 Redesign)

> Product contract for the redesigned GDELT ingestion pipeline.
> Precedence: spec.md > sub-spec > Plans.md.

## Purpose

Ingest GDELT 2.0 global news events (15-min batches) into a medallion data warehouse
(Bronze → Silver → Gold) with real parallel download, append-optimized storage,
data quality enforcement, and multi-engine consumption. Single-operator, production-grade,
local-first with S3-compatible object storage.

## Users And Workflows

- **Operator (single human)**: triggers backfills, watches freshness/drop-rate, responds to schema drift.
- **Analyst**: queries Silver/Gold via DuckDB locally.
- **BI (gated)**: multi-user BI via Trino — only if more than one concurrent analyst exists.

## Core Rules

1. **Masterfilelist stays source of truth.** Discovery + md5 checksums come from
   `masterfilelist.txt`. Deterministic URL `{YYYYMMDDHHMMSS}.export.CSV.zip` is the
   *download path only*. `lastupdate.txt` is a freshness hint, never authoritative.
   Snapshots of masterfilelist are archived every 15 min to enable publication-behavior analysis.
2. **Replacement is a first-class event.** Same `batch_ts` + different `source_md5` =
   replacement. Manifest keeps all revisions; unique key is `(batch_ts, source_md5)`.
   Only the latest revision is canonical. Never UPDATE md5 in place — that erases history.
   State machine: `gold_built → replacement_detected → reprocess_required → downloaded →
   silverized → gold_built`.
3. **Manifest is the checkpoint.** Single state-advancement surface: status transitions
   in Postgres. No separate checkpoint files.
4. **Status transition invariants (tested, not just documented):**
   - `status = downloaded` ⟺ a verified (size + md5) immutable Bronze object exists.
   - `status = silverized` ⟺ the Silver Parquet objects for that batch exist
     (uploaded, hive-partitioned under `silver/events/event_date=…/`).
   - `status = gold_built` ⟺ the full Gold transaction committed.
   - Status is committed only AFTER the artifact is verified/committed, never before.
5. **Idempotency via analytical fingerprint.** Re-running batch N times yields identical
   analytical state, asserted as: `row_count`, `count(distinct GlobalEventID)`,
   `sum(NumMentions)`, `max(batch_ts)` — not row count alone.
6. **One parallelism model: chunked mapping + async.** Airflow dynamic task mapping over
   *chunks* of slots (1 mapped task = 1 chunk = N slots). Inside each worker, `aiohttp`
   concurrency = C. Total HTTP parallelism ≈ mapped_tasks × C. No slot-level mapping with
   aiohttp concurrency 1; no double-parallelism ambiguity.
7. **Schema evolution via SchemaRegistry.** Registry-driven resolution
   (`schema_version, column_count, column_names, mapping, parser_mode`), never scattered
   `if len(columns) == N` branches. Unknown count → quarantine + `schema_drift` event +
   pipeline continues. Pipeline degrades, never breaks.
8. **Storage**: MinIO (S3-compatible). Silver/Gold = hive-partitioned Parquet
   trees (spike 2.0 decision, 2026-08-29 — no Iceberg, no catalog service).
   Bronze = plain objects addressed by immutable content identity (`batch_ts` + `source_md5`),
   not `batch_ts` alone. Only the pipeline writes; consumers read.
9. **Partitioning**: `event_date` for silver/fact; dims unpartitioned; `batch_ts` kept
   as a column (ingestion order), never a partition key.
10. **Quarantine canonicalization contract.** `_row_hash = SHA-256` over raw field values:
    UTF-8, fields joined by `\x1f` (unit separator), stable null representation (`\x00`),
    never Python object repr. Dedup key `(batch_ts, _row_hash)`; hash persisted as column.
11. **Lineage is preserved.** `batch_ts` + `_row_hash` kept in Silver and Gold `fact_events`.
    Every Gold row must be traceable Gold → Silver → Bronze batch → original zip.
12. **`permanently_missing` = retry window exhausted**, not "file provably absent".
    Slot states: `< publish_grace_period` → pending; past grace window → late;
    past hard threshold → `permanently_missing`. Exact thresholds come from spike 0.2b.
13. **Dimensions are current-state, not SCD2.** `dim_actor` / `dim_geography` hold the
    latest known attributes per key. Historical dimension changes are out of scope.
14. **Freshness SLI**: latest `batch_ts` age < 30 min during normal operation;
    drop-rate spike and freshness breach emit alerts (webhook).
15. **Bronze retention = 90-day immutable audit window** (not an eternal audit trail).
    Recovery horizon is bounded by this window; data older than 90 days cannot be restored
    from Bronze.

## Data And Contracts

| Table / Path | Shape |
|---|---|
| `bronze_manifest` (Postgres) | `batch_ts, source_url, source_md5, source_size, revision, status, last_attempt_ts, dq_status`; **unique `(batch_ts, source_md5)`**; status ∈ new, downloaded, silverized, gold_built, failed, permanently_missing, replacement_detected, reprocess_required |
| `masterfilelist_snapshots` (Postgres) | `snapshot_ts, batch_ts, url, size, md5` — 15-min archive for behavior analysis |
| Bronze objects (MinIO) | `s3://bronze/batch_ts={ts}/{md5}/{ts}.export.CSV.zip` — raw, immutable, content-addressed |
| `silver.events` (Parquet) | 61-col GDELT schema + `event_date`, `ingest_ts`, `batch_ts`, `_row_hash`; hive partition `event_date` (`silver/events/event_date=X/{ts}-{md5[:8]}.parquet`) |
| `gold.fact_events` | `GlobalEventID, event_date, EventCode, Actor1Code, Actor2Code, ActionGeo_FeatureID, GoldsteinScale, NumMentions, AvgTone, SOURCEURL, batch_ts, _row_hash`; hive partition `event_date` (`gold/fact_events/event_date=X/`) |
| `gold.dim_actor` / `gold.dim_geography` | unpartitioned current-state Parquet at fixed keys `gold/dim_actor/current.parquet` / `gold/dim_geography/current.parquet` (overwritten per build), deduped on `ActorCode` / `Geo_FeatureID` |
| `quarantine` | `batch_ts, _row_hash, raw_row, reason, detected_at`; dedup `(batch_ts, _row_hash)` |
| `pipeline_metrics` | `run_ts, stage, freshness, drop_rate, lag, download_bytes, download_duration, silver_row_count, gold_row_count, quarantine_row_count, schema_version, batch_status_counts` |

## Non-Goals

- No streaming / Kafka. 15-min batch is the SLA.
- No Databricks, no cloud-vendor lock-in.
- No multi-writer concurrency on tables (single pipeline writer).
- No GKG / Mentions / translation streams — `export.CSV.zip` events only (v1 scope, current code).
- No multi-node Airflow HA.
- No SCD2 dimension history.
- Pre-2015-02-18 backfill (GDELT 1.0, 26-col) out of scope.

## Open Decisions

- ~~Iceberg vs plain partitioned Parquet~~ — resolved by spike 2.0 (2026-08-29):
  plain partitioned Parquet wins (see ADR-008).
- `publish_grace_period` / `permanently_missing` threshold values — resolved by spike 0.2b
  (no historical masterfilelist archive exists today; collection starts now).
- Trino inclusion — gated on real multi-user BI demand (task 4.3; gate currently unmet).
- GlobalEventID duplicate rate allowed value — resolved by DQ measurement (task 3.2).

## Links

- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) — ADRs 001–010 (002/003/005/006/007 superseded by this redesign; 008/009 record the v2 storage + manifest decisions)
- [docs/SCHEMA_EVOLUTION.md](docs/SCHEMA_EVOLUTION.md) — schema registry + runbook
- [docs/SETUP.md](docs/SETUP.md) — setup
- [Plans.md](Plans.md) — task ledger
