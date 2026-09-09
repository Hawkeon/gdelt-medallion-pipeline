# Spike 0.1 — Baseline Performance: Current Pipeline Bottlenecks

> Historical report (2026-08-26): measures the retired v1 PySpark + Delta
> pipeline that motivated the v2 redesign. The v1 code it references
> (`apps/`, `build/`) and the Spark bench scripts/JSON were purged with the
> rest of v1 on 2026-09-07; the measurements quoted below remain
> evidence-of-record for the download/append decisions.

Date: 2026-08-26
Task: Plans.md 0.1 — "Measure current bottleneck: download wall-clock for a 1-day
backfill (current sequential loop), Silver MERGE vs APPEND cost"

## Scope

Two measurements on the CURRENT pipeline (`spark_deployment/`):

1. **Download wall-clock** for a 1-day backfill (96 × 15-min slots), replicating the
   current sequential driver-side loop exactly.
2. **Silver MERGE vs APPEND cost** per batch, on copies of the real silver Delta table.

Method + numbers below. Bench scripts in this directory; raw JSON in `results/`.

## Environment

- Host: Fedora Linux, Python 3.14, single machine (local-first target).
- Source: `http://data.gdeltproject.org/gdeltv2/masterfilelist.txt` (GDELT v2).
- Measured day: `20260825` (most recent complete day at time of run).
- Current pipeline state: silver `events_delta` table = 52,257 rows, 63 columns,
  58 commits, 1 logical file in current version, **58 physical parquet files on disk**
  (189,302 physical rows vs 52,257 logical — old file versions never vacuumed).
- Engines used: Python `requests` (download, faithful replica of current code);
  Spark 4.2.0 + delta-spark, `local[4]`, 4g driver (the actual current engine).

## 1. Download wall-clock (1-day backfill, sequential)

Current path (`apps/bronze/ingest_bronze.py` → `build/assets/bronze_assets.py`
→ `build/utils/http.py`): one fresh `requests.Session` per file, `Retry` adapter
(3 retries, 0.3 backoff, 5xx forcelist), streamed 8192-B chunks, **no md5
verification, no per-request timeout, no connection reuse**, driver-side sequential
`for` loop.

Two passes over the same 96 deterministic slot URLs:

| Pass | Mode | Slots | OK | Total wall-clock | Throughput | Avg/file | p95 | Max |
|------|------|-------|-----|------------------|------------|----------|-----|-----|
| 1 | fresh session per file (current) | 96 | 96 | **95.0 s** | 0.073 MB/s | 0.99 s | 1.76 s | 3.09 s |
| 2 | one shared session (redesign lower bound) | 96 | 96 | **37.6 s** | 0.185 MB/s | 0.39 s | 0.86 s | 1.66 s |

Total payload for the day: 6.97 MB (avg ~73 KB/zip in this environment).
Re-running the script produces a new JSON (timestamps + per-file timings vary with
the server); `results/download_results.json` is the measurement-of-record.

masterfilelist measurement method: partial timed download, one-off probe:
`curl -sL --max-time 30 http://data.gdeltproject.org/gdeltv2/masterfilelist.txt -o /tmp/mfl_part`
→ 878 KB in 30 s ≈ 29 KB/s; `Content-Length` = 127,030,071, so full fetch ≈
127 MB / 29 KB/s ≈ 73 min. Not scripted.

Reproducing: run scripts from this directory. Downloads land in `/tmp/gdelt_spike_dl`,
bench tables in `/tmp/gdelt_spike_bench_spark` — delete manually after re-runs to
avoid `/tmp` growth. `bench_merge_append_spark.py` regenerates its bronze source
parquet into the work dir (needs duckdb + pyarrow + pyspark + delta-spark).

### Findings

- **Connection setup dominates, not bandwidth.** Reusing one session is 2.5× faster
  with identical bytes — per-file TCP+TLS+HTTP handshake is ~0.6 s of the ~0.99 s/file.
  The sequential loop is latency-bound: 96 handshakes serialized.
- **masterfilelist fetch is the hidden dominant bottleneck.** `masterfilelist.txt` is
  127 MB in this environment and the server throttles bulk fetches to ~29 KB/s
  (measured: 878 KB in 30 s). Full fetch ≈ **~70 minutes**, and the current pipeline
  re-fetches it on every 15-min run. This dwarfs the 95 s/day download cost.
- Extrapolation for the redesign: chunked mapping (e.g. 6 chunks × aiohttp
  concurrency 8) with connection reuse bounds the same 96 slots to single-digit
  minutes even at measured throttled rates (37.6 s serial / 8 ≈ ~5 s + scheduler
  overhead).

## 2. Silver MERGE vs APPEND cost

Current path (`apps/silver/ingest_silver.py` → `build/assets/silver_assets.py`
→ `build/io/delta_io.py`): every batch runs a Delta MERGE with predicate
`target.GlobalEventID = source.GlobalEventID`, `update_set` = all columns,
`insert_set` = all columns.

Two cases, 3 reps each, on fresh copies of the real silver table (52,257 rows,
1 logical file), Spark 4.2.0 + delta-spark `local[4]`:

| Case | Rows in | Op | Median | Min | Max | Files added | Δ_log bytes |
|------|---------|-----|--------|-----|-----|-------------|-------------|
| replay_10k_overlap | 10,000 | append | 3.24 s | 2.84 s | 4.51 s | +1 | +15.7 KB |
| replay_10k_overlap | 10,000 | merge | **4.01 s** | 3.80 s | 5.51 s | +4 | +29.6 KB |
| fresh_bronze_batch | 1,116 | append | 2.58 s | 2.41 s | 2.67 s | +1 | +15.2 KB |
| fresh_bronze_batch | 1,116 | merge | **3.07 s** | 3.03 s | 3.18 s | +1 | +16.0 KB |

### Findings

- **MERGE premium ≈ +19–24% per batch at this scale** (update path: 4.0 s vs 3.2 s;
  insert path: 3.1 s vs 2.6 s). Both operations are dominated by a ~2.5 s fixed
  Spark job floor on a 52k-row table.
- **MERGE cost grows with table size; APPEND stays flat.** The update path must scan
  and rewrite matched files (+4 files vs +1 for the 1-file table; log growth ~2×).
  At production scale (millions of rows), the merge scan+rewrite cost scales with
  the table while append-only stays flat per batch. This supports the redesign
  direction: append + dedup auditing instead of per-batch full-table MERGE.
- Daily write overhead at 15-min cadence with current all-MERGE path:
  ~96 × 3–4 s ≈ 5–6.5 min/day of pure Spark write jobs (plus downloads, plus
  mfl fetch ~70 min in this environment).
- Physical/logical file gap (58 vs 1) confirms vacuum/orphan cleanup is needed —
  numbers back Plans.md task 2.5.

## Conclusion

1. **Sequential download loop is latency-bound, not bandwidth-bound**: 95 s for
   96 slots, 2.5× reducible by connection reuse alone, ~order-of-magnitude with
   the planned chunked-mapping + aiohttp model.
2. **masterfilelist fetch (127 MB @ ~29 KB/s ≈ 70 min) is the current pipeline's
   dominant cost** — not the zips. The redesign must not fetch it eagerly per run:
   snapshot collection, `lastupdate.txt` freshness hint, and cached/incremental
   reads (Plans.md 0.2a/1.3 design) are justified by measurement.
3. **Per-batch MERGE is affordable at small scale (+19–24% over append) but its cost
   scales with table size**; append + audit (spec rule 11/Plans 3.3) is the
   cheaper 15-min-cadence write path. Storage spike 2.0 should re-measure at
   production-scale row counts.
4. Current pipeline gaps confirmed by inspection during measurement: no md5
   verification on download, no download timeout, no `batch_ts` in silver
   (no lineage), 58 un-vacuumed physical files. All addressed by the redesign spec.
