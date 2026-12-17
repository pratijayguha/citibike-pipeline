#!/usr/bin/env python
"""Always-on GBFS poller: feed bytes -> gzip -> GCS, once a minute (decision D8).

Each feed has its own interval (FEEDS below, decisions D29-D31): station_status
every minute, ebikes_at_stations (GBFS 1.1) every 5 minutes, and the station,
system and pricing feeds hourly. Every feed is also fetched once on start.
Only official GBFS endpoints listed in the published discovery files (D27).
Object path (D9, D31):
    raw/gbfs/<feed>/dt=YYYY-MM-DD/<feed>_<YYYYMMDDTHHMMSSZ>.json.gz
The payload is the feed's bytes, unchanged. No pandas, no GCS SDK: google-auth
plus requests keeps resident memory near 40 MB.

Environment:
    GCP_SA_JSON       service-account key JSON (the content, not a path), or
    GOOGLE_APPLICATION_CREDENTIALS  path to the key file (local runs)
    GCS_BUCKET        default citibike-raw-landing-dump
    GBFS_BASE         default https://gbfs.lyft.com/gbfs/2.3/bkn/en
    GBFS_V1_BASE      default https://gbfs.lyft.com/gbfs/1.1/bkn/en
    POLL_OFFSET_S     second within the minute to poll at, default 30
                      (the PC collector polls at :05, so names never collide)
    POLL_ONCE=1       one cycle then exit (smoke test)
"""
from __future__ import annotations

import gzip
import json
import logging
import os
import signal
import sys
import time
from datetime import datetime, timezone
from urllib.parse import quote

import requests
from google.auth.transport.requests import AuthorizedSession
from google.oauth2 import service_account

log = logging.getLogger("poller")

BUCKET = os.environ.get("GCS_BUCKET", "citibike-raw-landing-dump")
BASE = os.environ.get("GBFS_BASE", "https://gbfs.lyft.com/gbfs/2.3/bkn/en").rstrip("/")
BASE_V1 = os.environ.get("GBFS_V1_BASE", "https://gbfs.lyft.com/gbfs/1.1/bkn/en").rstrip("/")
OFFSET = int(os.environ.get("POLL_OFFSET_S", "30"))
UA = "citibike-pipeline (portfolio project; GBFS poller)"
# (feed name, base URL, interval in minutes). A feed is due when minute-of-day % interval == 0.
FEEDS = [
    ("station_status", BASE, 1),
    ("ebikes_at_stations", BASE_V1, 5),      # GBFS 1.1 only; e-bike battery data (D28)
    ("station_information", BASE, 60),
    ("system_alerts", BASE, 60),
    ("system_information", BASE, 60),
    ("system_hours", BASE, 60),
    ("system_calendar", BASE, 60),
    ("system_regions", BASE, 60),
    ("system_pricing_plans", BASE, 60),
    ("vehicle_types", BASE, 60),
]
SCOPE = ["https://www.googleapis.com/auth/devstorage.read_write"]

_stop = False


def _handle_stop(signum, _frame):
    global _stop
    _stop = True
    log.info("signal %s: stopping after this cycle", signum)


def credentials():
    raw = os.environ.get("GCP_SA_JSON")
    if raw:
        return service_account.Credentials.from_service_account_info(json.loads(raw), scopes=SCOPE)
    path = os.environ.get("GOOGLE_APPLICATION_CREDENTIALS")
    if not path:
        sys.exit("set GCP_SA_JSON or GOOGLE_APPLICATION_CREDENTIALS")
    return service_account.Credentials.from_service_account_file(path, scopes=SCOPE)


def object_name(feed: str, ts: datetime) -> str:
    return f"raw/gbfs/{feed}/dt={ts:%Y-%m-%d}/{feed}_{ts:%Y%m%dT%H%M%SZ}.json.gz"


def due_feeds(ts: datetime, first: bool) -> list[tuple[str, str]]:
    """(feed, base) pairs to poll at this minute."""
    minute_of_day = ts.hour * 60 + ts.minute
    return [(f, b) for f, b, every in FEEDS if first or minute_of_day % every == 0]


def fetch(http: requests.Session, feed: str, base: str, deadline: float) -> bytes:
    """GET the feed, retrying until `deadline`. Returns bytes that parse as a GBFS doc."""
    delay, last = 2.0, None
    while True:
        try:
            r = http.get(f"{base}/{feed}.json", timeout=20, headers={"User-Agent": UA})
            r.raise_for_status()
            body = r.content
            doc = json.loads(body)
            if not isinstance(doc, dict) or "data" not in doc:
                raise ValueError("response has no 'data' key")
            return body
        except Exception as e:  # network, HTTP, JSON
            last = e
        if time.time() + delay > deadline:
            raise RuntimeError(f"fetch {feed} failed: {type(last).__name__}: {last}")
        time.sleep(delay)
        delay = min(delay * 2, 10)


def upload(gcs: AuthorizedSession, name: str, data: bytes, deadline: float) -> bool:
    """Create the object; never overwrite (ifGenerationMatch=0). True if written, False if it existed."""
    url = (f"https://storage.googleapis.com/upload/storage/v1/b/{BUCKET}/o"
           f"?uploadType=media&ifGenerationMatch=0&name={quote(name, safe='')}")
    delay, last = 1.0, None
    while True:
        try:
            r = gcs.post(url, data=data, timeout=30,
                         headers={"Content-Type": "application/gzip"})
            if r.status_code == 412:
                return False
            if r.status_code < 300:
                return True
            last = f"HTTP {r.status_code}: {r.text[:200]}"
            if r.status_code < 500 and r.status_code != 429:
                raise RuntimeError(f"upload {name} failed: {last}")
        except requests.RequestException as e:
            last = f"{type(e).__name__}: {e}"
        if time.time() + delay > deadline:
            raise RuntimeError(f"upload {name} failed: {last}")
        time.sleep(delay)
        delay = min(delay * 2, 10)


def cycle(http, gcs, first: bool) -> tuple[int, int]:
    """One poll. Returns (files written, errors)."""
    ts = datetime.now(timezone.utc).replace(microsecond=0)
    deadline = time.time() + 50  # must finish before the next minute's poll
    ok = err = 0
    for feed, base in due_feeds(ts, first):
        try:
            body = fetch(http, feed, base, deadline)
            name = object_name(feed, ts)
            if upload(gcs, name, gzip.compress(body, 6), deadline):
                ok += 1
            else:
                log.warning("%s already exists, skipped", name)
        except Exception as e:
            err += 1
            log.error("%s", e)
    return ok, err


def sleep_to_next(offset: int):
    now = time.time()
    nxt = (now // 60) * 60 + offset
    if nxt <= now + 0.5:
        nxt += 60
    while not _stop and time.time() < nxt:
        time.sleep(min(1.0, nxt - time.time()))


def main() -> int:
    logging.basicConfig(level=logging.INFO, stream=sys.stdout,
                        format="%(asctime)s %(levelname)s %(message)s")
    signal.signal(signal.SIGTERM, _handle_stop)
    signal.signal(signal.SIGINT, _handle_stop)
    gcs = AuthorizedSession(credentials())
    http = requests.Session()
    once = os.environ.get("POLL_ONCE") == "1"
    log.info("poller start: bucket=%s base=%s offset=:%02d", BUCKET, BASE, OFFSET)
    first, n, errs = True, 0, 0
    while not _stop:
        if not (once and first):
            sleep_to_next(OFFSET)
            if _stop:
                break
        ok, err = cycle(http, gcs, first)
        n += 1
        errs += err
        log.info("cycle %d: %d written, %d errors (total errors %d)", n, ok, err, errs)
        first = False
        if once:
            return 1 if err else 0
    return 0


if __name__ == "__main__":
    sys.exit(main())
