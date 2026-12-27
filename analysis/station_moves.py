"""Look back for Citi Bike stations that moved. Read-only; writes a CSV and prints a summary.

A station that stops and a new one that starts close by, soon after, is a suspected move.
Rules, limits and results: docs/station_moves.md.

    python analysis/station_moves.py [--pages DIR] [--out docs/station_moves.csv]

--pages is a folder of saved copies of https://citibikenyc.com/service, used only to confirm matches.
"""

import argparse
import csv
import html
import json
import re
from datetime import date, timedelta
from math import asin, cos, radians, sin, sqrt
from pathlib import Path

PROJECT = "citibike-pipeline-517921"
MAX_METERS, STRONG_METERS = 250, 100
MIN_DAYS, MAX_DAYS, STRONG_DAYS = -7, 90, 7
MIN_TRIPS = 100
QUIET_DAYS = 14  # no trips for this long at the edge of the trip data counts as stopped or not yet started
CODE = re.compile(r"^(?!1234\.)\d{4}\.\d{1,2}(_Pillar)?$")  # leaves out workshops, labs and demo docks

TRIPS_SQL = """
with t as (
    select start_station_short_name as code, start_station_name as name, date(started_at_local) as d,
        start_latitude as lat, start_longitude as lon
    from staging.stg_citibike__trips where start_station_short_name is not null
),
days as (
    select code, d, count(*) as n, min(name) as name,
        approx_quantiles(lat, 2)[offset(1)] as lat, approx_quantiles(lon, 2)[offset(1)] as lon
    from t group by 1, 2
)
select code, min(d) as first_day, max(d) as last_day, sum(n) as trips,
    array_agg(name order by d desc limit 1)[offset(0)] as name,
    array_agg(lat ignore nulls order by d desc limit 1)[offset(0)] as lat,
    array_agg(lon ignore nulls order by d desc limit 1)[offset(0)] as lon
from days group by 1
"""
LIVE_SQL = """
with open_now as (
    select station_id, countif(is_renting) > count(*) / 2 as open_now
    from staging.stg_gbfs__station_status
    where polled_at > timestamp_sub(current_timestamp(), interval 24 hour) group by 1
)
select short_name as code, station_id, logical_or(is_current) as is_live, coalesce(logical_or(o.open_now), false) as open_now,
    date(min(valid_from), 'America/New_York') as first_seen,
    date(max(if(is_current, null, valid_to)), 'America/New_York') as gone,
    array_agg(station_name order by valid_from desc limit 1)[offset(0)] as name,
    array_agg(latitude order by valid_from desc limit 1)[offset(0)] as lat,
    array_agg(longitude order by valid_from desc limit 1)[offset(0)] as lon
from marts.dim_station left join open_now as o using (station_id) group by 1, 2
"""


def is_station_code(code):
    return bool(code and CODE.match(code))


def meters(a, b):
    la, lb = radians(a["lat"]), radians(b["lat"])
    dlat, dlon = lb - la, radians(b["lon"] - a["lon"])
    return 12_742_000 * asin(sqrt(sin(dlat / 2) ** 2 + cos(la) * cos(lb) * sin(dlon / 2) ** 2))


def match_moves(stopped, started, min_days=MIN_DAYS, max_days=MAX_DAYS):
    """Pair each stopped station with at most one started station; strong and close pairs win."""
    pairs = []
    for o in stopped:
        for n in started:
            gap = (n["day"] - o["day"]).days
            if o["code"] == n["code"] or not min_days <= gap <= max_days:
                continue
            m = meters(o, n)
            if m < MAX_METERS:
                strong = m < STRONG_METERS and abs(gap) <= STRONG_DAYS
                pairs.append({"old": o, "new": n, "meters": m, "days": gap, "confidence": "strong" if strong else "possible"})
    pairs.sort(key=lambda p: (p["confidence"] != "strong", p["meters"], abs(p["days"])))
    out, used_old, used_new = [], set(), set()
    for p in pairs:
        if p["old"]["code"] not in used_old and p["new"]["code"] not in used_new:
            out.append(p)
            used_old.add(p["old"]["code"])
            used_new.add(p["new"]["code"])
    return out


def norm(s):
    """Street names as a set, so 'A & B' equals 'B & A'."""
    s = re.sub(r"\band\b", "&", re.sub(r"\([^)]*\)", " ", s.lower()))
    for long, short in (("street", "st"), ("avenue", "ave"), ("square", "sq"), ("place", "pl")):
        s = re.sub(rf"\b{long}\b", short, s)
    return frozenset(re.sub(r"[^a-z0-9 ]", "", re.sub(r"\s+", " ", part)).strip() for part in s.split("&"))


def page_status(old, new, lines):
    """confirmed = the page says old relocated to new; new=None checks the old name only."""
    found = "not found"
    for line in lines:
        m = re.match(r"(.+?) (?:removed|relocated)\b(?: to (.+?)(?: (?:for|following|due) .*)?$)?", line)
        if m and norm(m[1]) == norm(old):
            if new and m[2] and norm(m[2]) == norm(new):
                return "confirmed"
            found = "old station listed"
    return found


def page_lines(folder):
    lines = set()
    for f in Path(folder).glob("*.html"):
        t = re.sub(r"(?s)<(script|style).*?</\1>", "", f.read_text(errors="replace"))
        t = re.sub(r"</?(?:b|i|a|span|strong|em|u|font)\b[^>]*>", "", t)
        for line in html.unescape(re.sub(r"<[^>]+>", "\n", t)).split("\n"):
            if re.search(r"relocated|removed|reinstalled", line):
                lines.add(re.sub(r"\s+", " ", line).strip())
    return sorted(lines)


def stops_and_starts(trips, live):
    """Combine the trip year with the live feed, so moves after the last trip file are covered too.

    A station that went quiet but is renting again now is returned apart: it paused, it did not move.
    """
    last_trip_day = max(t["last_day"] for t in trips)
    first_trip_day = min(t["first_day"] for t in trips)
    live_start = min(s["first_seen"] for s in live)
    by_code = {}
    for s in live:
        by_code.setdefault(s["code"], []).append(s)
    trips = [t for t in trips if is_station_code(t["code"]) and t["trips"] >= MIN_TRIPS and t["lat"]]
    codes = {t["code"] for t in trips}
    stopped, started, reopened = [], [], []
    for t in trips:
        rows = by_code.get(t["code"], [])
        live_now = any(r["is_live"] for r in rows)
        quiet = t["last_day"] < last_trip_day - timedelta(days=QUIET_DAYS)
        if quiet or not live_now:
            gone = max((r["gone"] for r in rows if r["gone"]), default=None)
            day = t["last_day"] if quiet or gone is None else gone
            target = reopened if any(r["is_live"] and r["open_now"] for r in rows) else stopped
            target.append({**t, "day": day, "live_now": live_now, "source": "trips" if day == t["last_day"] else "live"})
        if t["first_day"] > first_trip_day + timedelta(days=QUIET_DAYS):
            started.append({**t, "day": t["first_day"], "live_now": live_now, "source": "trips"})
    for code, rows in by_code.items():
        if is_station_code(code) and code not in codes:
            first = min(rows, key=lambda r: r["first_seen"])
            source = "live" if first["first_seen"] > live_start else "opened between the trip data and the live data"
            started.append({**first, "day": first["first_seen"], "trips": 0, "live_now": any(r["is_live"] for r in rows), "source": source})
    return stopped, started, reopened


def id_changes(live):
    """Same place, different station_id: the station did not move, only its id changed."""
    gone = [s for s in live if not s["is_live"]]
    return [(g, s) for g in gone for s in live if s["is_live"] and s["station_id"] != g["station_id"] and meters(g, s) < 5]


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--pages")
    ap.add_argument("--out", default="docs/station_moves.csv")
    a = ap.parse_args()
    from google.cloud import bigquery

    client = bigquery.Client(project=PROJECT)
    cfg = bigquery.QueryJobConfig(maximum_bytes_billed=20 * 10**9)
    jobs = [client.query(q, job_config=cfg) for q in (TRIPS_SQL, LIVE_SQL)]
    trips, live = ([dict(r) for r in j.result()] for j in jobs)
    stopped, started, reopened = stops_and_starts(trips, live)
    moves = match_moves(stopped, started)
    lines = page_lines(a.pages) if a.pages else []
    rows = []
    for p in moves:
        o, n = p["old"], p["new"]
        rows.append({
            "old_code": o["code"], "old_name": o["name"], "old_last_day": o["day"], "new_code": n["code"], "new_name": n["name"],
            "new_first_day": n["day"], "meters": round(p["meters"]), "days_between": p["days"], "confidence": p["confidence"],
            "service_page": page_status(o["name"], n["name"], lines) if lines else "not checked",
            "old_trips": o["trips"], "new_trips": n["trips"], "old_in_feed_now": o["live_now"], "new_in_feed_now": n["live_now"],
            "new_date_from": n["source"],
        })
    matched = {p["old"]["code"] for p in moves}
    for o in stopped + reopened:
        if o["code"] not in matched:
            label = "reopened" if o in reopened else "unexplained"
            rows.append({"old_code": o["code"], "old_name": o["name"], "old_last_day": o["day"], "confidence": label,
                         "service_page": page_status(o["name"], None, lines) if lines else "not checked",
                         "old_trips": o["trips"], "old_in_feed_now": o["live_now"]})
    order = {"strong": 0, "possible": 1, "unexplained": 2, "reopened": 3}
    rows.sort(key=lambda r: (order[r["confidence"]], r["old_last_day"]))
    with open(a.out, "w", newline="") as f:
        w = csv.DictWriter(f, list(next(r for r in rows if "new_code" in r)), lineterminator="\n")
        w.writeheader()
        w.writerows(rows)
    control = match_moves(stopped, started, 91, 188)
    print(json.dumps({
        "stopped": len(stopped), "started": len(started),
        "by_confidence": {k: sum(r["confidence"] == k for r in rows) for k in order},
        "service_page": {k: {s: sum(r["confidence"] == k and r["service_page"] == s for r in rows) for s in ("confirmed", "old station listed", "not found")} for k in order},
        "wrong_time_control": {"under_100m": sum(c["meters"] < 100 for c in control), "under_250m": len(control)},
        "trips_total": sum(t["trips"] for t in trips), "trips_at_moved_old_codes": sum(p["old"]["trips"] for p in moves),
        "unexplained_in_feed_but_switched_off": sum(r["confidence"] == "unexplained" and r["old_in_feed_now"] for r in rows),
        "id_changes": [f"{g['name']}: {g['station_id']} -> {s['station_id']}" for g, s in id_changes(live)],
    }, indent=1, default=str))


if __name__ == "__main__":
    main()
