-- 003_alert_events.sql — alert dedup state (spec rule 14)
--
-- Freshness breach / drop-rate spike → webhook, deduped per kind so a
-- paging storm never fires while an outage persists. One row per alert
-- kind: last successful fire time; a check inside min_interval for the
-- same kind stays quiet. Applied in filename order via
-- /docker-entrypoint-initdb.d on a FRESH volume only;
-- pipeline.alert.ensure_alert_table keeps existing DBs in sync.

CREATE TABLE alert_events (
    kind      TEXT        PRIMARY KEY,
    fired_at  TIMESTAMPTZ NOT NULL,
    detail    TEXT        NOT NULL
);
