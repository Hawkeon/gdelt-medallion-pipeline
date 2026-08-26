"""Spike 0.1a: measure sequential download wall-clock for a 1-day backfill (96 slots).

Replicates the CURRENT download path faithfully:

- ``build/utils/http.py download_file()``: one fresh ``requests.Session`` per file,
  ``Retry`` adapter (3 retries, 0.3 backoff, 5xx forcelist), streamed chunks of 8192 B.
- No connection reuse, no md5 verification (current code does not verify md5),
  no per-request timeout (current code passes no timeout).
- ``build/assets/bronze_assets.py download_batch()``: driver-side sequential loop.

Pass B (``--pass2``) measures the same loop with ONE shared session as a lower bound
for the redesign (aiohttp connection reuse).

URLs are built deterministically (``{YYYYMMDDHHMMSS}.export.CSV.zip``) — the loop cost
is identical to mfl-discovered URLs; masterfilelist fetch overhead is measured
separately via a timed partial download (see README "masterfilelist" note).

Usage:
    python3 bench_download.py [--day YYYYMMDD] [--pass2] [--out DIR] [--results-dir DIR]
"""
import argparse
import json
import logging
import os
import sys
import time
from datetime import datetime, timezone

import requests
from requests.adapters import HTTPAdapter
# faithful to build/utils/http.py — current code imports Retry this way
from requests.packages.urllib3.util.retry import Retry

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logger = logging.getLogger("bench_download")

STATUS_FORCELIST = [500, 502, 503, 504]


def get_request_session(retries: int = 3, backoff_factor: float = 0.3) -> requests.Session:
    """Same as build/utils/http.py get_request_session()."""
    session = requests.Session()
    retry = Retry(
        total=retries,
        read=retries,
        connect=retries,
        backoff_factor=backoff_factor,
        status_forcelist=STATUS_FORCELIST,
    )
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    return session


def download_file(session: requests.Session, url: str, local_path: str) -> None:
    """Same shape as build/utils/http.py download_file() — no timeout, stream 8192."""
    with session.get(url, stream=True) as r:
        r.raise_for_status()
        with open(local_path, "wb") as f:
            for chunk in r.iter_content(chunk_size=8192):
                f.write(chunk)


def build_day_entries(day: str) -> list[tuple[int, str, int, str]]:
    """Build 96 deterministic slot URLs for one day.

    GDELT export URLs are deterministic: {YYYYMMDDHHMMSS}.export.CSV.zip.
    masterfilelist.txt (127 MB in this environment, server-throttled) is not
    needed to measure the download loop itself.
    """
    entries: list[tuple[int, str, int, str]] = []
    for slot in range(96):
        hh = slot // 4
        mm = (slot % 4) * 15
        ts = int(f"{day}{hh:02d}{mm:02d}00")
        url = f"http://data.gdeltproject.org/gdeltv2/{ts}.export.CSV.zip"
        entries.append((ts, url, 0, ""))
    return entries


def run_pass(entries: list[tuple[int, str, int, str]], out_dir: str, shared_session: bool) -> dict:
    """Sequential download of all entries. Returns per-file records + summary."""
    os.makedirs(out_dir, exist_ok=True)
    session = get_request_session() if shared_session else None
    records: list[dict] = []
    t_start = time.perf_counter()
    for i, (ts, url, size, md5) in enumerate(entries):
        local = os.path.join(out_dir, url.split("/")[-1])
        t0 = time.perf_counter()
        try:
            if session is None:
                download_file(get_request_session(), url, local)
            else:
                download_file(session, url, local)
            seconds = time.perf_counter() - t0
            actual = os.path.getsize(local) if os.path.exists(local) else size
            records.append({"mode": "shared" if shared_session else "fresh", "i": i, "batch_ts": ts,
                            "bytes": actual, "seconds": round(seconds, 3), "ok": True})
        except Exception as e:  # noqa: BLE001 — faithful: current loop logs and continues
            seconds = time.perf_counter() - t0
            records.append({"mode": "shared" if shared_session else "fresh", "i": i, "batch_ts": ts,
                            "bytes": size, "seconds": round(seconds, 3), "ok": False, "error": str(e)})
            logger.warning("batch %s failed: %s", ts, e)
        if (i + 1) % 12 == 0:
            logger.info("pass progress %d/%d (%.1fs elapsed)", i + 1, len(entries), time.perf_counter() - t_start)

    total_s = time.perf_counter() - t_start
    ok_records = [r for r in records if r["ok"]]
    total_bytes = sum(r["bytes"] for r in ok_records)
    per_file = sorted(r["seconds"] for r in ok_records)
    pct = lambda p: per_file[int(p * (len(per_file) - 1))] if per_file else 0.0  # noqa: E731
    summary = {
        "mode": "shared" if shared_session else "fresh",
        "slots": len(entries),
        "ok": len(ok_records),
        "failed": len(records) - len(ok_records),
        "total_wall_clock_s": round(total_s, 2),
        "total_bytes": total_bytes,
        "throughput_MB_s": round(total_bytes / 1e6 / total_s, 3) if total_s else 0,
        "per_file_s_min": round(min(per_file), 3) if per_file else None,
        "per_file_s_max": round(max(per_file), 3) if per_file else None,
        "per_file_s_avg": round(sum(per_file) / len(per_file), 3) if per_file else None,
        "per_file_s_p50": round(pct(0.50), 3),
        "per_file_s_p95": round(pct(0.95), 3),
        "per_file_s_p99": round(pct(0.99), 3),
    }
    return {"summary": summary, "records": records}


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--day", default="20260825")
    p.add_argument("--pass2", action="store_true")
    p.add_argument("--out", default="/tmp/gdelt_spike_dl")
    p.add_argument("--results-dir", default=None)
    args = p.parse_args()

    entries = build_day_entries(args.day)
    logger.info("day %s: %d deterministic slots", args.day, len(entries))

    results = {"day": args.day, "fetched_at_utc": datetime.now(timezone.utc).isoformat(), "passes": []}
    results["passes"].append(run_pass(entries, os.path.join(args.out, "fresh"), shared_session=False))
    if args.pass2:
        results["passes"].append(run_pass(entries, os.path.join(args.out, "shared"), shared_session=True))

    print(json.dumps({f"pass{i}": r["summary"] for i, r in enumerate(results["passes"], 1)}, indent=2))

    out_json = os.path.join(args.results_dir or ".", "download_results.json")
    os.makedirs(os.path.dirname(out_json) or ".", exist_ok=True)
    with open(out_json, "w") as f:
        json.dump(results, f, indent=2)
    logger.info("results written to %s", out_json)


if __name__ == "__main__":
    sys.exit(main())
