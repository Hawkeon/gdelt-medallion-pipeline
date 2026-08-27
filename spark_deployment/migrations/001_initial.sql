-- 001_initial.sql — GDELT pipeline state database (Postgres)
--
-- Schema contract: spec.md "Data And Contracts" (v2 redesign).
-- Applied in filename order via /docker-entrypoint-initdb.d on a FRESH volume only.
-- Re-run during development: `docker compose down -v` (drops all data volumes).
-- Migration framework (e.g. alembic) replaces this skeleton later.

-- ---------------------------------------------------------------------------
-- bronze_manifest — the pipeline checkpoint (spec rule 3: manifest = checkpoint).
-- All revisions kept: a replacement INSERTs a new (batch_ts, source_md5) row
-- and bumps `revision`; md5 is never UPDATE-ed in place (spec rule 2).
-- Latest revision per batch_ts is canonical.
-- Invariant (spec rule 4, tested in task 1.7): status='downloaded' implies a
-- verified (size + md5) immutable Bronze object exists — committed AFTER verify.
-- ---------------------------------------------------------------------------
CREATE TABLE bronze_manifest (
    batch_ts        TIMESTAMPTZ NOT NULL,
    source_url      TEXT        NOT NULL,
    source_md5      TEXT        NOT NULL,
    source_size     BIGINT,
    revision        INTEGER     NOT NULL DEFAULT 1,
    status          TEXT        NOT NULL DEFAULT 'new'
        CHECK (status IN (
            'new', 'downloaded', 'silverized', 'gold_built', 'failed',
            'permanently_missing', 'replacement_detected', 'reprocess_required'
        )),
    last_attempt_ts TIMESTAMPTZ,
    dq_status       JSONB,
    created_ts      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (batch_ts, source_md5)
);

CREATE INDEX bronze_manifest_batch_revision_idx
    ON bronze_manifest (batch_ts, revision DESC);  -- canonical-revision lookup
CREATE INDEX bronze_manifest_status_idx
    ON bronze_manifest (status);                   -- worker slot scanning

-- ---------------------------------------------------------------------------
-- masterfilelist_snapshots — 15-min archive of masterfilelist.txt for
-- publication-behavior analysis (spec rule 1; collected by task 0.2a).
-- ---------------------------------------------------------------------------
CREATE TABLE masterfilelist_snapshots (
    snapshot_ts TIMESTAMPTZ NOT NULL,
    batch_ts    TIMESTAMPTZ NOT NULL,
    url         TEXT        NOT NULL,
    size        BIGINT,
    md5         TEXT,
    PRIMARY KEY (snapshot_ts, batch_ts, url)
);

CREATE INDEX masterfilelist_snapshots_batch_idx
    ON masterfilelist_snapshots (batch_ts);

-- ---------------------------------------------------------------------------
-- quarantine — rows rejected by DQ checks.
-- Canonicalization contract (spec rule 10): _row_hash = SHA-256 over raw field
-- values, UTF-8, joined by \x1f, null as \x00, never Python object repr.
-- Dedup key (batch_ts, _row_hash); hash persisted as column.
-- ---------------------------------------------------------------------------
CREATE TABLE quarantine (
    batch_ts    TIMESTAMPTZ NOT NULL,
    _row_hash   TEXT        NOT NULL,
    raw_row     TEXT        NOT NULL,
    reason      TEXT        NOT NULL,
    detected_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (batch_ts, _row_hash)
);

-- ---------------------------------------------------------------------------
-- pipeline_metrics — one row per stage per run (spec Data And Contracts).
-- freshness/lag/duration in seconds; drop_rate is a 0..1 fraction.
-- ---------------------------------------------------------------------------
CREATE TABLE pipeline_metrics (
    run_ts               TIMESTAMPTZ      NOT NULL,
    stage                TEXT             NOT NULL,
    freshness            DOUBLE PRECISION,              -- sec, latest batch_ts age
    drop_rate            DOUBLE PRECISION,              -- 0..1 fraction
    lag                  DOUBLE PRECISION,              -- sec
    download_bytes       BIGINT,
    download_duration    DOUBLE PRECISION,              -- sec
    silver_row_count     BIGINT,
    gold_row_count       BIGINT,
    quarantine_row_count BIGINT,
    schema_version       TEXT,
    batch_status_counts  JSONB,                         -- status -> count map
    PRIMARY KEY (run_ts, stage)
);
