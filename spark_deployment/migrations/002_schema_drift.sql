-- 002_schema_drift.sql — schema-drift event store (spec rule 7)
--
-- Unknown column count → quarantine + `schema_drift` event + pipeline
-- continues (automates the ADR-004 runbook). One row per drift batch;
-- PK (batch_ts, column_count) dedups reprocessing. Applied in filename
-- order via /docker-entrypoint-initdb.d on a FRESH volume only;
-- pipeline.drift.ensure_drift_table keeps existing DBs in sync.

CREATE TABLE schema_drift_events (
    batch_ts      TIMESTAMPTZ NOT NULL,
    column_count  INTEGER     NOT NULL,
    known_counts  JSONB       NOT NULL,   -- registry counts at detection time
    reason        TEXT        NOT NULL,
    detected_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (batch_ts, column_count)
);
