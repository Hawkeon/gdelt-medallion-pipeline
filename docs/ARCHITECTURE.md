# Architecture Decision Records

## ADR-001: Medallion Architecture (Bronze / Silver / Gold)

### Status
Accepted

### Context
GDELT provides raw CSV data updated every 15 minutes with no built-in schema enforcement. Downstream analytics (Superset/Trino) need clean, typed data with consistent schema.

### Decision
Three-layer medallion pattern:

- **Bronze**: Immutable raw files as downloaded. Serves as audit trail and source of truth. Written once, never modified.
- **Silver**: Cleaned, type-enforced, deduplicated Delta tables. Bad records quarantined separately. Enables reprocessing without re-downloading.
- **Gold**: Star schema (`fact_events`, `dim_actor`, `dim_geography`) for BI queries. Pre-joined and optimized for analytical workloads.

### Consequences
- Each layer is independently reprocessable from the one below
- Bronze ↔ Silver boundary is where data quality enforcement lives
- Gold is derived from Silver — no direct GDELT coupling

---

## ADR-002: Delta Lake for All Tables

### Status
Accepted

### Context
The pipeline needs ACID upserts (GDELT data is deduplicated by GlobalEventID), time-travel for reprocessing, and schema enforcement without dropping rows.

### Decision
Delta Lake as the storage format for Bronze manifest, Silver events, and Gold dimension/fact tables.

Key Delta features used:
- `MERGE` for idempotent upserts (only insert new event IDs)
- `OPTIMIZE` + Z-Order for query performance
- `VACUUM` for storage reclamation
- `timestamp` metadata for pipeline monitoring

### Consequences
- Delta 3.2.0 used consistently across Dockerfile, requirements.txt, and spark_session.py
- All tables are partitionable by `batch_ts` for time-range queries
- Schema evolution handled at the Silver layer via column-count detection

---

## ADR-003: Thread-Based Parallelism in Spark Apps

### Status
Accepted

### Context
Bronze download and Silver processing are I/O-bound (network + file parsing). Spark's JVM-side parallelism via `spark.submit.deployMode=cluster` handles the heavy computation. But Python-side orchestration (downloading, silverizing) was sequential.

### Decision
`ThreadPoolExecutor` in both `ingest_bronze.py` and `ingest_silver.py`:
- Each thread gets its own `SparkSession` via thread-local storage
- Checkpointing is thread-safe (file locking via `fcntl`)
- Configurable parallelism via `--parallelism` CLI arg (default 4)

### Consequences
- Bronze and Silver processes handle multiple batches concurrently
- No cross-thread Spark session sharing (each thread owns its session)
- Checkpoint file is the coordination point for crash recovery

---

## ADR-004: Schema Evolution via Column-Count Detection

### Status
Accepted

### Context
GDELT's schema has changed between versions (57 → 58 → 61 columns). A hardcoded 61-column schema silently drops or malforms records when GDELT adds columns. We needed graceful handling without pipeline breakage.

### Decision
Schema detector in `build/schemas/schema_detector.py`:
1. Reads first data row from bronze CSV
2. Counts tab characters to get actual column count
3. Matches against known schema registry by column count
4. Falls back to most recent stable schema (v2, 61 cols) with a warning

If GDELT releases v3 with a new column count:
- Pipeline logs a warning and uses v2 schema
- Bad records increase (mismatched column count → quarantine)
- Operations team gets alerted via warning log
- Manual schema version can be pinned via explicit schema param

### Consequences
- Pipeline never crashes on schema change — it degrades gracefully
- Increased quarantine rate signals a GDELT schema change
- Schema versions are versioned in `build/schemas/` for future pinning
