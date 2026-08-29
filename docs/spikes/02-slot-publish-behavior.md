# Spike 0.2b — Slot publish behavior (gap / late-publish / replacement)

Analysis of `masterfilelist_snapshots` to quantify GDELT publication
behavior and recommend `publish_grace_period` + `permanently_missing`
thresholds (spec rule 12 placeholders until this spike).

## Data

| Metric | Value |
|---|---|
| Snapshots analyzed | 31 |
| Observation days | 2026-08-27 (24 snaps, 11:16-17:16 UTC) + 2026-08-29 (7 snaps, 13:31-14:00 UTC) |
| Downtime gap | ~44 h (2026-08-27 17:16 → 2026-08-29 13:30) — machine off, no snapshots |
| Batch span (14-day window) | 2026-08-13 11:30 → 2026-08-29 14:00 UTC |
| Distinct batches | 1547 |

## 1. Gap rate: 0%

Expected 15-min grid slots in window: **1547**. Observed distinct
batch_ts: **1547**. Missing: **0**.

GDELT publishes every 15-min slot without exception in this window.
`permanently_missing` is therefore an anomaly terminal state, not a
routine one.

## 2. Late-publish rate

Measured as `first_seen − batch_ts` for the 26 batches born during the
Aug 27 observation window (batches born during downtime excluded —
their first observation is the downtime boundary, not GDELT).

| Delay bucket | Count |
|---|---|
| ≤ 15 min | 19 |
| 15-60 min | 6 |
| > 1 h | 1 (downtime artifact, see below) |

The 6 real late batches measured 17-39 min. Measurement is coarse:
snapshot cadence was irregular (up to 52-min gaps — 127 MB fetch +
`max_active_runs=1`), so delays are upper bounds at snapshot
granularity. True late-publish is at most ~40 min in this sample;
the 20-40 min range is genuinely real (slots absent from snapshots
taken 5-20 min after their nominal time).

The single `>1 h` row (batch 17:15 Aug 27, first seen 13:30 Aug 29,
delay 1 d 20 h) is a **downtime artifact**: the batch was born at the
last snapshot boundary before shutdown. Excluded from the rate.

## 3. Md5 replacement rate: 0%

Batches with >1 distinct md5 across all 31 snapshots: **0** — including
comparisons across the 44-hour gap (same batch md5 Aug 27 vs Aug 29).

Replacements are rare. Spec rule 2 machinery stays first-class, but no
replacement events observed in the sample.

## Threshold recommendation

| Parameter | Current placeholder | Recommended | Rationale |
|---|---|---|---|
| `publish_grace_period` | 4 h | **2 h** | Observed max true delay ~40 min; 2 h = 3× margin, cheap (slots just stay `new`) |
| `permanently_missing` | 7 d | **7 d (keep)** | Gap rate 0% — terminal state should only fire on true anomalies; no evidence to shorten |

Apply to `pipeline/downloader.py::DownloadConfig` (defaults) + DAG
params. Re-verify after 7 more accumulation days (spike follow-up) —
sample is one observation day; 2 h grace assumes the observed 40-min
max is representative.

## Appendix — queries

Gap rate:
```sql
WITH expected AS (
  SELECT generate_series('2026-08-13 11:30'::timestamptz,
                         '2026-08-29 14:00'::timestamptz, interval '15 min') AS slot
), actual AS (SELECT DISTINCT batch_ts FROM masterfilelist_snapshots)
SELECT count(*), count(a.batch_ts), count(*) - count(a.batch_ts) AS missing
FROM expected e LEFT JOIN actual a ON a.batch_ts = e.slot;
```

Late-publish (Aug 27 window only):
```sql
WITH obs AS (
  SELECT batch_ts, min(snapshot_ts) AS first_seen
  FROM masterfilelist_snapshots
  WHERE batch_ts >= '2026-08-27 11:00' AND batch_ts < '2026-08-27 17:30'
  GROUP BY batch_ts
)
SELECT count(*) FILTER (WHERE first_seen - batch_ts <= interval '15 min') AS within_15min,
       count(*) FILTER (WHERE first_seen - batch_ts > interval '15 min'
                     AND first_seen - batch_ts <= interval '1 hour') AS late_up_to_1h,
       count(*) FILTER (WHERE first_seen - batch_ts > interval '1 hour') AS late_over_1h
FROM obs;
```

Replacement rate:
```sql
SELECT count(*) FROM (
  SELECT batch_ts FROM masterfilelist_snapshots
  GROUP BY batch_ts HAVING count(DISTINCT md5) > 1
) r;
```
