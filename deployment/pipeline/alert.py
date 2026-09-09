"""Alerting (task 5.1): freshness breach or drop-rate spike → webhook.

Spec rule 14: freshness SLI — newest batch_ts age < 30 min during normal
operation; freshness breach and drop-rate spike emit alerts (webhook).

Health evaluation reads bronze_manifest canonical rows (latest revision per
batch_ts — same CTE as pipeline.metrics) over two windows:

- recent window (default 2 h): freshness = age of the newest batch_ts; an
  empty window is itself a breach (a batch is expected every 15 min).
- 24 h baseline ending where the recent window starts: drop-rate spike =
  recent permanently_missing share exceeding baseline share + delta. Both
  windows measured on canonical rows only, so replacement revisions never
  double-count.

Notification dedups per kind (alert_events table): one fire per kind per
min_interval (default 30 min) — no paging storm while an outage persists.
Each breach POSTs one JSON payload to the webhook; a failed POST is NOT
recorded so the next check retries. With no webhook configured the fire is
recorded + reported and dedup still applies.

Stages run this as a manual stage call (like silver/gold/maintenance) or
from cron; every run is idempotent.
"""
import json
import logging
import os
import urllib.error
import urllib.request
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

logger = logging.getLogger(__name__)

ALERT_KINDS = ("freshness", "drop_rate")


@dataclass(frozen=True)
class AlertBreach:
    """One threshold breach. value = measured figure, threshold = limit."""

    kind: str
    detail: str
    value: float | None = None
    threshold: float | None = None

    def payload(self, fired_at: datetime) -> dict[str, Any]:
        return {
            "kind": self.kind,
            "detail": self.detail,
            "value": self.value,
            "threshold": self.threshold,
            "fired_at": fired_at.isoformat(),
            "project": "gdelt",
        }


@dataclass(frozen=True)
class AlertConfig:
    freshness_max_seconds: float = 30 * 60  # spec rule 14: < 30 min
    drop_recent_min: int = 120  # spike measurement window
    drop_baseline_h: int = 24  # baseline window ending at recent start
    drop_spike_delta: float = 0.05  # recent rate must EXCEED baseline + delta
    min_interval_seconds: float = 30 * 60  # dedup between same-kind fires
    webhook_url: str = ""
    http_timeout_s: float = 10.0

    @classmethod
    def from_env(cls) -> "AlertConfig":
        """GDETL_ALERT_* overrides; unset vars keep the defaults."""

        def _num(name: str, default: float, cast=float):
            raw = os.environ.get(f"GDETL_ALERT_{name}")
            return cast(raw) if raw is not None else default

        return cls(
            freshness_max_seconds=_num("FRESHNESS_MAX_SECONDS", 30 * 60),
            drop_recent_min=_num("DROP_RECENT_MIN", 120, int),
            drop_baseline_h=_num("DROP_BASELINE_H", 24, int),
            drop_spike_delta=_num("DROP_SPIKE_DELTA", 0.05),
            min_interval_seconds=_num("MIN_INTERVAL_SECONDS", 30 * 60),
            webhook_url=os.environ.get("GDETL_ALERT_WEBHOOK_URL", ""),
            http_timeout_s=_num("HTTP_TIMEOUT_S", 10.0),
        )


def ensure_alert_table(conn) -> None:
    """CREATE TABLE IF NOT EXISTS — idempotent on fresh and existing DBs
    (matches migrations/003_alert_events.sql)."""
    with conn.cursor() as cur:
        cur.execute(
            "CREATE TABLE IF NOT EXISTS alert_events ("
            "    kind      TEXT        PRIMARY KEY,"
            "    fired_at  TIMESTAMPTZ NOT NULL,"
            "    detail    TEXT        NOT NULL"
            ")"
        )
    conn.commit()


def _window_stats(conn, since: datetime, until: datetime) -> dict[str, Any]:
    """Canonical-row totals over [since, until): total, permanently_missing
    count, newest batch_ts. Mirrors pipeline.metrics.collect_manifest_metrics'
    canonical CTE so both derive the same numbers."""
    with conn.cursor() as cur:
        cur.execute(
            "WITH canonical AS ("
            "  SELECT DISTINCT ON (batch_ts) batch_ts, status "
            "  FROM bronze_manifest "
            "  WHERE batch_ts >= %s AND batch_ts < %s "
            "  ORDER BY batch_ts, revision DESC"
            ") "
            "SELECT count(*) AS total, "
            "       count(*) FILTER (WHERE status = 'permanently_missing') "
            "           AS dropped, "
            "       max(batch_ts) AS newest "
            "FROM canonical",
            (since, until),
        )
        total, dropped, newest = cur.fetchone()
    return {"total": int(total), "dropped": int(dropped), "newest": newest}


def evaluate_health(conn, cfg: AlertConfig, now: datetime | None = None) -> list[AlertBreach]:
    """Compare manifest health against thresholds; returns breaches (empty =
    healthy). `now` is injectable for deterministic tests."""
    now = now or datetime.now(UTC)
    recent_start = now - timedelta(minutes=cfg.drop_recent_min)
    recent = _window_stats(conn, recent_start, now)
    breaches: list[AlertBreach] = []

    newest = recent["newest"]
    if newest is None:
        breaches.append(
            AlertBreach(
                "freshness",
                f"no_batches_in_window: no canonical batch since "
                f"{recent_start:%Y-%m-%d %H:%M:%S}Z",
            )
        )
    else:
        age_s = (now - newest).total_seconds()
        if age_s > cfg.freshness_max_seconds:
            breaches.append(
                AlertBreach(
                    "freshness",
                    f"newest_batch_age={age_s:.0f}s exceeds "
                    f"max {cfg.freshness_max_seconds:.0f}s (batch_ts {newest:%Y-%m-%d %H:%M:%S}Z)",
                    value=round(age_s, 1),
                    threshold=cfg.freshness_max_seconds,
                )
            )

    if recent["total"]:
        baseline = _window_stats(
            conn,
            now - timedelta(hours=cfg.drop_baseline_h),
            recent_start,
        )
        recent_rate = recent["dropped"] / recent["total"]
        baseline_rate = (
            baseline["dropped"] / baseline["total"] if baseline["total"] else 0.0
        )
        if recent_rate > baseline_rate + cfg.drop_spike_delta:
            breaches.append(
                AlertBreach(
                    "drop_rate",
                    f"drop_rate={recent_rate:.3f} ({recent['dropped']}/"
                    f"{recent['total']} recent) exceeds baseline "
                    f"{baseline_rate:.3f} + delta {cfg.drop_spike_delta}",
                    value=round(recent_rate, 4),
                    threshold=round(baseline_rate + cfg.drop_spike_delta, 4),
                )
            )
    return breaches


def _send_webhook(cfg: AlertConfig, breach: AlertBreach, fired_at: datetime) -> bool:
    """POST one breach payload; True only on HTTP success."""
    if not cfg.webhook_url:
        return True  # no sink configured — log-only fires still record+dedup
    request = urllib.request.Request(
        cfg.webhook_url,
        data=json.dumps(breach.payload(fired_at)).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=cfg.http_timeout_s) as resp:
            return 200 <= resp.status < 300
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        logger.warning("alert webhook delivery failed: %s", exc)
        return False


def notify(conn, cfg: AlertConfig, breaches: list[AlertBreach],
           now: datetime | None = None) -> list[str]:
    """Deliver breaches, deduped per kind. Returns the kinds fired this call.
    Delivery failure is NOT recorded — the next check retries."""
    now = now or datetime.now(UTC)
    ensure_alert_table(conn)
    fired: list[str] = []
    for breach in sorted(breaches, key=lambda b: b.kind):
        with conn.cursor() as cur:
            cur.execute(
                "SELECT fired_at FROM alert_events WHERE kind = %s",
                (breach.kind,),
            )
            row = cur.fetchone()
        if row is not None and (now - row[0]).total_seconds() < cfg.min_interval_seconds:
            continue
        if not _send_webhook(cfg, breach, now):
            continue
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO alert_events (kind, fired_at, detail) "
                "VALUES (%s, %s, %s) "
                "ON CONFLICT (kind) DO UPDATE SET fired_at = EXCLUDED.fired_at, "
                "detail = EXCLUDED.detail",
                (breach.kind, now, breach.detail),
            )
        fired.append(breach.kind)
        logger.warning(
            "alert fired: kind=%s detail=%s", breach.kind, breach.detail
        )
    conn.commit()
    return fired


def run_health_check(conn, cfg: AlertConfig | None = None,
                     now: datetime | None = None) -> list[str]:
    """One health pass: evaluate + notify. Returns fired alert kinds.
    cfg defaults to AlertConfig.from_env() — a manual stage call:
    `python -c "import psycopg, pipeline.alert; ..."` or cron."""
    cfg = cfg or AlertConfig.from_env()
    breaches = evaluate_health(conn, cfg, now=now)
    if not breaches:
        return []
    return notify(conn, cfg, breaches, now=now)
