# Spike 2.0 — Storage decision: Iceberg (Lakekeeper) vs plain partitioned Parquet

Decision basis: published benchmarks + vendor/community docs, matched
against this project's real workload profile. No local benchmark run
(decision is dominated by workload-shape facts, not marginal numbers —
see "Project profile" below).

**Decision: plain partitioned Parquet. Task 2.1 (Lakekeeper) is not
applicable and is skipped.**

## Project profile (facts that drive the decision)

| Fact | Value | Iceberg relevance |
|---|---|---|
| Writers | 1 (Airflow, LocalExecutor) | Iceberg's multi-writer ACID = unused |
| Readers | 1 analyst, DuckDB | No multi-engine concurrency |
| Bronze batch size | ~100 KB per zip | Extreme small-file case |
| Daily ingest | 96 slots ≈ 10 MB/day raw | Metadata would dwarf data |
| Workload | append-only, no updates/deletes | Time travel / delete files = unused |
| Schema | 3 known column counts (57/58/61), registry-driven | Schema evolution = unused |
| Object store | local MinIO, no per-request cost | Iceberg's request-amplification harm mostly evaporates locally, but planning cost stays |
| Trino gate | "only if ≥2 concurrent analysts" — not met | Iceberg's main draw (multi-engine on same table) = unused |
| Idempotency need | covered by manifest pre-filter (spec 2.3) | Replaces Iceberg's transaction guarantee |

## Metric table (researched, with sources)

| Metric | Plain Parquet | Iceberg | Evidence |
|---|---|---|---|
| Write time (small batch) | 1 file write | **3–4 file writes per commit** (data + manifest + manifest list + metadata JSON), called "commit amplification" | [Dremio Iceberg v4](https://www.dremio.com/blog/apache-iceberg-v4-efficiency-rewrite/) |
| Write time (cloud-scale, same engine) | comparable | comparable (899.47 vs 915.70 DPU-hours) | [AWS Glue benchmark via getoto.net](https://noise.getoto.net/tag/amazon-emr-on-eks/#7) |
| Query speed — DuckDB local | **baseline (read_parquet)** | **8–10× slower scan** (`iceberg_scan()` 8.25 s vs `read_parquet()` 0.918 s on same 4 GB file, single-threaded scan path; open issue #419; extension experimental) | [duckdb/duckdb-iceberg#419](https://github.com/duckdb/duckdb-iceberg/issues/419), [DuckDB Iceberg docs](https://duckdb.org/docs/current/core_extensions/iceberg/overview) |
| Query speed — cloud multi-engine (Spark/Glue) | baseline | up to 52% faster via manifest pruning | [AWS Glue benchmark](https://noise.getoto.net/tag/amazon-emr-on-eks/#7) — benefits are at scale, not this project's shape |
| Compressed data size | same Parquet bytes | 10–16% less storage on S3 (metadata-driven layout) | [AWS Glue benchmark](https://noise.getoto.net/tag/amazon-emr-on-eks/#7) |
| File count | 1 file per batch (then compacted by us) | 3–4 per commit → "small file explosion" (100 batches = 300–400 files) | [Quesma practical limitations](https://quesma.com/blog/apache-iceberg-practical-limitations-2025/), [DuckLake comparison](https://blog.csdn.net/sinat_41567654/article/details/161591309) |
| Metadata size | 0 | metadata.json can exceed 100 MB at 10k+ snapshots; per-commit cascade even for tiny changes | [Dremio small-files problem](https://subsurface2.dremio.com/blog/apache-iceberg-small-files-problem-causes-fixes-and-prevention/) |
| Query planning | none (files under partition prefix) | scales with manifest-entry count; 10k small files = 10k entries; 1M files → 30–60 s planning | [IOMETE anti-patterns](https://iomete.com/resources/blog/apache-iceberg-production-antipatterns-2026) |
| Compaction | rewrite per event_date with polars/DuckDB (already spec'd 2.5) | same, PLUS metadata maintenance chain (compact → expire snapshots → remove orphans → rewrite manifests, in order) | [IOMETE](https://iomete.com/resources/blog/apache-iceberg-production-antipatterns-2026), [DataCamp maintenance course](https://campus.datacamp.com/courses/apache-iceberg-from-zero-to-production-data-lakehouse/operating-and-optimizing-apache-iceberg) |
| Operational components | +0 | **+2** (Lakekeeper Rust binary + its Postgres backend), plus bootstrap/warehouse management API, `LAKEKEEPER__` config, ~1 GB RAM / 2 cores | [Lakekeeper install docs](https://deepwiki.com/lakekeeper/lakekeeper/2.1-installation) |

## Why the cloud-scale Iceberg wins don't transfer

The AWS benchmark's 52% read speedup comes from manifest pruning across
many files at Glue/EMR scale. Our DuckDB path would use the experimental
`iceberg` extension, which today scans **single-threaded** (8–10× slower
than `read_parquet`, open issue) — the one consumer we have would get
the worst of it. Iceberg wins when multiple engines (Spark/Trino/Flink/
DuckDB/Polars) share tables with concurrent writers. Here: one writer,
one reader, one machine.

Community guidance matches: skip Iceberg for small datasets /
append-only / single-writer / stable schema / read-optimized workloads
([Quesma](https://quesma.com/blog/apache-iceberg-practical-limitations-2025/),
[Zetaris](https://kbase.zetaris.com/knowledge/zetaris-integrates-with-apache-iceberg/),
[Athena guidance via geeklogbook](http://geeklogbook.com/when-should-you-use-iceberg-with-athena-partitioning-strategies-and-best-practices/)):
"maintenance is worthwhile at the petabyte scale but questionable at the
gigabyte scale."

## Consequences for the plan

| Item | Effect |
|---|---|
| 2.1 Lakekeeper | **Skipped** (conditional on Iceberg) |
| 2.2/2.3 | Polars writes partitioned Parquet direct to MinIO; idempotency = manifest pre-filter + 3× fingerprint assertion (spec unchanged) |
| 2.5 | Compaction = single-step rewrite per event_date; no snapshot/manifest/orphan chain |
| 4.1 | DuckDB `read_parquet` path (the "if 2.0 picks Parquet" branch already in spec) |
| 4.4 | Spark connection doc stays optional: point Spark at the same MinIO Parquet paths |
| 5.6 ADR-008 | Write as "Delta → plain partitioned Parquet (Iceberg rejected, see spike 2.0)" |

## Revisit trigger

Adopt Iceberg later if: a second writer engine appears, concurrent
multi-analyst reads materialize (Trino gate passes), or time-travel
queries become a real requirement. Nothing in this decision is
irreversible — Parquet files are the Iceberg data layer anyway.
