# Operations: backfill, bulk path operations, DR (tasks 5.2 / 5.3)

v2 pipeline = pure-Python stages against Postgres (manifest state) +
MinIO (Parquet trees). Every operation below is a *windowed stage rerun*:
stages are pre-filtered by manifest status, so re-running over an
already-advanced window is a no-op (spec rules 3–4, ADR-009).

## Backfill (task 5.2 runbook)

Backfill = pick a missing window and run each stage over it in order.
Nothing special to enable — the same code paths as incremental runs, with
`since`/`until` bounds.

### 1. Find the gap

```sql
-- canonical rows per status in the window
SELECT status, count(*) FROM (
  SELECT DISTINCT ON (batch_ts) batch_ts, status
  FROM bronze_manifest
  WHERE batch_ts >= '2026-07-01' AND batch_ts < '2026-08-01'
  ORDER BY batch_ts, revision DESC
) c GROUP BY status;
```

Gap slots (GDELT 404s) stay `new` until the grace window (4 h) — they are
not gaps yet. Only slots past the hard threshold (7 days) become
`permanently_missing` and are not retried (spec rule 12).

### 2. Download the window (chunked bulk path)

Slots download through the same chunked worker as incremental runs —
deterministic URLs, no masterfilelist fetch needed for a known window:

```bash
cd spark_deployment
python - <<'PY'
import asyncio, psycopg
from minio import Minio
from datetime import datetime, UTC
from pipeline.manifest import select_due_batches
from pipeline.downloader import DownloadConfig, run_worker

conn = psycopg.connect("postgresql://gdetl:gdetl@127.0.0.1:5432/gdetl")
client = Minio("127.0.0.1:9000", access_key="gdetl", secret_key="gdetlsecret", secure=False)
batches = select_due_batches(conn, since=datetime(2026, 7, 1, tzinfo=UTC), until=datetime(2026, 8, 1, tzinfo=UTC))
print("due:", len(batches), "— raise DownloadConfig.concurrency to go faster")
print(asyncio.run(run_worker(conn, client, DownloadConfig(concurrency=8), batches)))
conn.commit()  # stages advance manifest status via the caller's transaction
PY
```

`run_worker` retries transient errors, verifies md5, and advances status
only after the verified Bronze object exists. Kill it any time and rerun —
it resumes where it stopped (idempotent by manifest state). The worker
opens no transaction of its own — `conn.commit()` is mandatory or every
transition rolls back at exit.

### 3. Silverize → gold → maintenance → verify

```bash
python - <<'PY'
import os, psycopg
from minio import Minio
from datetime import datetime, UTC
from pipeline.silver import run_silver
from pipeline.gold import run_gold
from pipeline.maintenance import rewrite_data_files

conn = psycopg.connect("postgresql://gdetl:gdetl@127.0.0.1:5432/gdetl")
client = Minio("127.0.0.1:9000", access_key="gdetl", secret_key="gdetlsecret", secure=False)
since, until = datetime(2026, 7, 1, tzinfo=UTC), datetime(2026, 8, 1, tzinfo=UTC)
os.makedirs("/tmp/gdetl-work", exist_ok=True)  # stage work dir must exist
print(run_silver(conn, client, "bronze", "/tmp/gdetl-work", since=since, until=until))
print(run_gold(conn, client, "bronze", "/tmp/gdetl-work", since=since, until=until))
conn.commit()  # stage runs commit their manifest transitions here
PY
```

Stage runs pre-filter on manifest status, so a killed gold run resumes
without rework, but the manifest transition (e.g. `downloaded →
silverized`) is committed only when you `conn.commit()`. Run long windows
in the background — gold mirrors every Silver object to the work dir
first, so a full month can take tens of minutes of wall time.

Then run `rewrite_data_files` (compaction) and the audits — see
`pipeline/*.py` module docstrings for the exact call shapes. Verify with
the read path (mirror the prefix, then query):

```bash
mc mirror --overwrite local/bronze/silver/events ./silver
mc mirror --overwrite local/bronze/gold ./gold
# expected: rows per event_date inside the window; counts match source days
duckdb.sql("SELECT CAST(event_date AS VARCHAR) day, count(*) FROM read_parquet('silver/**/*.parquet', hive_partitioning=true) GROUP BY day").show()
```

### 4. What a full run looks like

Measured day-equivalents from the spike reports: a 1-day window ≈ 96
slots ≈ ~2 min of download wall-clock at v2 concurrency; silverize/gold
are single-digit seconds per batch. A 1-month window (≈ 2,880 slots,
~7 MB of payload in this environment) completes in well under an hour of
download time — the dominant cost is the per-file HTTP handshake, so
raise `DownloadConfig.concurrency` before widening the window.

## Bulk path operations

| Operation | Command | Notes |
|-----------|---------|-------|
| Read-path mirror | `mc mirror --overwrite local/bronze/silver/events ./silver` | mirror whole prefixes, never single objects — dims are global current-state tables |
| Restore-then-mirror | `mc cp --recursive --version-id …` / minio-py `copy_object` | see DR below |
| Compaction | `rewrite_data_files(conn, client, bucket, work_dir, window)` | merges each `event_date` partition into one `compacted-{md5[:8]}.parquet` |
| Orphan sweep | `delete_orphan_files(…)` | removes objects no manifest revision references; never touches `_pending/` (lifecycle-owned) |
| Snapshot retention | `expire_snapshots(conn, retention_days=30)` | masterfilelist_snapshots archive trim |
| Schema-drift replay | add count to `REGISTRY` then rerun window | see [SCHEMA_EVOLUTION.md](SCHEMA_EVOLUTION.md) |

## DR (task 5.3)

**Recovery horizon: Bronze retention window (90 days).** Raw zips expire
via the MinIO ILM rule on `batch_ts=` (spec rule 15, task 5.4). Restoring
data older than 90 days is unsupported — Bronze is an audit window, not
an eternal archive. Within the window everything below is rebuildable:
Silver/Gold are pure functions of Bronze + the manifest (re-run the
stages); the only external dependency is the manifest itself (Postgres
volume — back it up with the compose stack).

### Verify versioning

```bash
podman run --rm --network gdetl -e MC_HOST_gdetl="http://gdetl:gdetlsecret@minio:9000" \
  docker.io/minio/mc:RELEASE.2025-08-13T08-35-41Z version info gdetl/bronze
# → gdetl/bronze versioning is enabled
```

### Restore drill (exercised 2026-09-07)

An accidental delete leaves the object recoverable — MinIO keeps the
previous version behind the delete marker:

```bash
mc ls --versions gdetl/bronze/<path>          # marker + the PUT version + its versionId
# restore = server-side copy of the wanted version back to the same key:
```

```python
from minio import Minio
from minio.commonconfig import CopySource
c = Minio("127.0.0.1:9000", access_key="gdetl", secret_key="gdetlsecret", secure=False)
c.copy_object("bronze", "<path>", CopySource("bronze", "<path>", version_id="<versionId>"))
```

Verified on a throwaway object: upload (2 rows) → `rm` (delete marker) →
`copy_object` from the pre-delete `version_id` → row count matches the
original (2/2). Row-count parity is the accept check — restore drills
assert content equality, not just object existence.

### Rebuild path (Silver/Gold loss)

Drop the silver/gold prefixes (or a partition) and re-run the windowed
stages from Backfill step 3 — manifest pre-filters skip nothing that is
already `gold_built`, so only the missing artifacts rebuild.
