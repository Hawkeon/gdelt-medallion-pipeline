"""Alerting (task 5.1 DoD): freshness breach (> 30 min) or drop-rate spike
→ webhook fires.

Spec rule 14: freshness SLI = newest batch_ts age < 30 min during normal
operation; freshness breach and drop-rate spike emit webhook alerts.

Health evaluation reads bronze_manifest canonical rows (latest revision per
batch_ts, same CTE as pipeline.metrics) over two windows: a 2 h recent
window (freshness + spike measurement) and a 24 h baseline ending where
the recent window starts (spike = recent drop rate exceeding baseline +
delta). An empty recent window is a freshness breach — a batch is expected
every 15 min.

Notification dedups per kind (alert_events table, min_interval between
same-kind fires) and POSTs one JSON payload per breach kind to the
configured webhook. A failed POST is NOT recorded, so the next check
retries. No webhook configured → the fire is recorded + reported (logged),
dedup still applies.

Aug 27 is unused by every other test file (checked 2026-09-07). Each test
owns a non-overlapping hour band on that day, so rows one test inserts
never fall inside another test's windows. Fired-alert state persists on
the shared container across pytest sessions, so each test wipes Aug 27
alert_events rows before it runs — assertions stay rerun-safe regardless
of session history or intra-file order.
"""
import json
import threading
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import psycopg
import pytest
from pipeline.alert import AlertConfig, evaluate_health, notify, run_health_check
from pipeline.manifest import register_batch

# Hour bands (all 2026-08-27 UTC); newest-row age drives freshness:
#   breach   rows 02:00        now 04:00 — freshness breach test
#   spike    rows 07:00–07:30  now 08:00 — drop-rate spike test
#   clean    rows 11:45–11:55  now 12:00 — no-breach test
#   no-drop  rows 13:00–13:49  now 14:00 — rate within baseline delta
#   webhook  rows 15:00–15:45  now 16:00 — webhook fires (DoD)
#   empty    no rows           now 18:00 — empty-window breach test
#   dedup    no rows           now 20:00 — dedup then refire
NOW_BREACH = datetime(2026, 8, 27, 4, 0, tzinfo=UTC)
NOW_SPIKE = datetime(2026, 8, 27, 8, 0, tzinfo=UTC)
NOW_CLEAN = datetime(2026, 8, 27, 12, 0, tzinfo=UTC)
NOW_NODROP = datetime(2026, 8, 27, 14, 0, tzinfo=UTC)
NOW_WEBHOOK = datetime(2026, 8, 27, 16, 0, tzinfo=UTC)
NOW_EMPTY = datetime(2026, 8, 27, 18, 0, tzinfo=UTC)
NOW_DEDUP = datetime(2026, 8, 27, 20, 0, tzinfo=UTC)


@pytest.fixture(autouse=True)
def _wipe_aug27_alert_state(postgres):
    """Fired-at state persists on the shared container — remove this test
    day's rows so each test starts from a clean dedup slate."""
    with psycopg.connect(postgres) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "DELETE FROM alert_events WHERE fired_at >= %s",
                (datetime(2026, 8, 27, tzinfo=UTC),),
            )


def _ensure_status(conn, batch_ts, md5, target):
    from pipeline.manifest import canonical_row, transition_status

    row = canonical_row(conn, batch_ts)
    if row is not None and row["status"] != target:
        transition_status(conn, batch_ts, md5, target)


def _register(conn, ts, md5_letter, status="new"):
    """Idempotent register + status pin (rows persist across sessions)."""
    md5 = md5_letter * 32
    register_batch(conn, ts, f"http://gdelt/{md5_letter}.zip", md5)
    if status != "new":
        _ensure_status(conn, ts, md5, status)


class _Webhook:
    """Local HTTP sink: captures POST bodies for webhook assertions."""

    def __init__(self):
        self.received: list[dict] = []
        self._server = ThreadingHTTPServer(("127.0.0.1", 0), self._handler)
        threading.Thread(target=self._server.serve_forever, daemon=True).start()

    def _handler(self, *args):
        class Handler(BaseHTTPRequestHandler):
            sink = self

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                self.sink.received.append(body)
                self.send_response(200)
                self.end_headers()

            def log_message(self, *args):
                pass

        return Handler(*args)

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self._server.server_port}/hook"

    def close(self):
        self._server.shutdown()
        self._server.server_close()


def test_freshness_breach_when_newest_batch_older_than_30min(postgres):
    with psycopg.connect(postgres) as conn:
        _register(conn, NOW_BREACH - timedelta(hours=2), "x")
        breaches = evaluate_health(conn, AlertConfig(), now=NOW_BREACH)
    assert [b.kind for b in breaches] == ["freshness"]
    assert "7200" in breaches[0].detail  # age in seconds, not a generic message
    assert breaches[0].value == 7200.0


def test_freshness_ok_within_30min_and_no_drop_spike(postgres):
    """Clean state: no breach at all — freshness and drop_rate both fine."""
    with psycopg.connect(postgres) as conn:
        _register(conn, NOW_CLEAN - timedelta(minutes=5), "y", status="downloaded")
        _register(conn, NOW_CLEAN - timedelta(minutes=15), "z", status="downloaded")
        breaches = evaluate_health(conn, AlertConfig(), now=NOW_CLEAN)
    assert breaches == []


def test_empty_window_is_freshness_breach(postgres):
    """No canonical batch in the recent window — slots are expected every
    15 min, so an empty recent window is a freshness breach."""
    with psycopg.connect(postgres) as conn:
        breaches = evaluate_health(conn, AlertConfig(), now=NOW_EMPTY)
    assert [b.kind for b in breaches] == ["freshness"]
    assert "no_batches" in breaches[0].detail


def test_drop_rate_spike_fires_when_recent_exceeds_baseline(postgres):
    """1 permanently_missing of 3 recent slots (rate 1/3); the 24 h baseline
    holds only healthy rows → spike breach."""
    with psycopg.connect(postgres) as conn:
        _register(conn, NOW_SPIKE - timedelta(hours=1), "a", status="downloaded")
        _register(conn, NOW_SPIKE - timedelta(minutes=45), "b", status="downloaded")
        _register(conn, NOW_SPIKE - timedelta(minutes=30), "c", status="permanently_missing")
        breaches = evaluate_health(conn, AlertConfig(), now=NOW_SPIKE)
    assert [b.kind for b in breaches] == ["drop_rate"]
    assert breaches[0].value == pytest.approx(1 / 3, abs=1e-4)  # rounded to 4 dp


def test_no_drop_alert_when_recent_rate_within_baseline_delta(postgres):
    """A permanent-missing share inside the baseline delta does not fire —
    spike means recent rate > baseline rate + delta. Recent 1/8 vs baseline
    1/6 (the spike-test batch above) → 0.125 < 0.1667 + 0.05 → no breach."""
    with psycopg.connect(postgres) as conn:
        for i, letter in enumerate("defghijk"):
            _register(
                conn,
                NOW_NODROP - timedelta(hours=1) + timedelta(minutes=7 * i),
                letter,
                status="permanently_missing" if i == 0 else "downloaded",
            )
        breaches = evaluate_health(conn, AlertConfig(), now=NOW_NODROP)
    assert breaches == []


def test_webhook_fires_on_threshold_breach(postgres):
    """DoD: webhook fires on threshold breach — one POST per breach kind,
    JSON body carrying kind + value. Recent drop rate 1/2 vs baseline
    ~2/14 → fires; newest row is 15 min old → no freshness breach."""
    hook = _Webhook()
    try:
        with psycopg.connect(postgres) as conn:
            _register(conn, NOW_WEBHOOK - timedelta(minutes=15), "m", status="downloaded")
            _register(conn, NOW_WEBHOOK - timedelta(hours=1), "n", status="permanently_missing")
            fired = run_health_check(
                conn, AlertConfig(webhook_url=hook.url), now=NOW_WEBHOOK
            )
    finally:
        hook.close()
    assert fired == ["drop_rate"]
    assert len(hook.received) == 1
    assert hook.received[0]["kind"] == "drop_rate"
    assert hook.received[0]["value"] == 0.5


def test_failed_webhook_not_recorded_so_next_check_retries(postgres):
    """A failed POST is not recorded — the next check retries (delivery
    guarantee without a queue)."""
    received: list[int] = []

    class Flaky(BaseHTTPRequestHandler):
        def do_POST(self):
            self.rfile.read(int(self.headers["Content-Length"]))
            received.append(self.server.status)  # type: ignore[attr-defined]
            self.send_response(self.server.status)  # type: ignore[attr-defined]
            self.end_headers()

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Flaky)
    server.status = 500  # type: ignore[attr-defined]
    threading.Thread(target=server.serve_forever, daemon=True).start()
    cfg = AlertConfig(
        webhook_url=f"http://127.0.0.1:{server.server_port}/hook",
        drop_spike_delta=1.0,
    )
    try:
        with psycopg.connect(postgres) as conn:
            first = run_health_check(conn, cfg, now=NOW_DEDUP)
            server.status = 200  # type: ignore[attr-defined]
            second = run_health_check(conn, cfg, now=NOW_DEDUP + timedelta(minutes=1))
    finally:
        server.shutdown()
        server.server_close()
    assert first == []  # 500 → not fired, nothing recorded
    assert second == ["freshness"]  # retried, delivered
    assert received == [500, 200]


def test_same_kind_deduped_within_min_interval_then_refires(postgres):
    """Two checks 1 min apart fire one webhook; a check after min_interval
    fires again (dedup per kind in alert_events). Drop check disabled via a
    spike delta of 1.0 so only the freshness kind fires."""
    hook = _Webhook()
    cfg = AlertConfig(
        webhook_url=hook.url, min_interval_seconds=1800.0, drop_spike_delta=1.0
    )
    try:
        with psycopg.connect(postgres) as conn:
            first = run_health_check(conn, cfg, now=NOW_DEDUP)
            second = run_health_check(conn, cfg, now=NOW_DEDUP + timedelta(minutes=1))
            later = run_health_check(conn, cfg, now=NOW_DEDUP + timedelta(minutes=31))
    finally:
        hook.close()
    assert first == ["freshness"]  # empty window → no-batches breach
    assert second == []  # deduped — same kind within min_interval
    assert later == ["freshness"]  # refires after the interval
    assert len(hook.received) == 2


def test_notify_records_fire_without_webhook_and_from_env(postgres, monkeypatch):
    """No webhook configured → breach evaluated + recorded (dedup still
    applies) and reported; a check inside min_interval stays quiet.
    from_env honors GDETL_ALERT_* overrides with defaults untouched."""
    monkeypatch.setenv("GDETL_ALERT_WEBHOOK_URL", "")
    monkeypatch.setenv("GDETL_ALERT_FRESHNESS_MAX_SECONDS", "900")
    monkeypatch.setenv("GDETL_ALERT_DROP_RECENT_MIN", "60")
    monkeypatch.setenv("GDETL_ALERT_MIN_INTERVAL_SECONDS", "3600")
    cfg = AlertConfig.from_env()
    assert cfg.freshness_max_seconds == 900.0
    assert cfg.drop_recent_min == 60
    assert cfg.min_interval_seconds == 3600.0
    assert cfg.webhook_url == ""

    with psycopg.connect(postgres) as conn:
        breach = evaluate_health(conn, AlertConfig(), now=NOW_BREACH)[0]
        fired = notify(conn, AlertConfig(), [breach], now=NOW_BREACH)
        quiet = notify(conn, AlertConfig(), [breach], now=NOW_BREACH + timedelta(minutes=1))
    assert fired == ["freshness"]
    assert quiet == []
