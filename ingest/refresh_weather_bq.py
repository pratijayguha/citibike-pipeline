#!/usr/bin/env python
"""Append recent hourly NYC weather from Open-Meteo to BigQuery raw.weather_hourly.

Daily asset in the Dagster job. Fetches the archive API for the last N days and
the forecast API's past days (the archive lags by a few days), then appends with
a free load job. raw.weather_hourly is append-only; stg_weather__hourly keeps one
row per hour, preferring 'archive' over 'forecast' and then the latest fetch.
No pandas: the transform image stays small.
"""
from __future__ import annotations

import argparse
import logging
import os
import sys
from datetime import date, datetime, timedelta, timezone

import requests
from google.cloud import bigquery

log = logging.getLogger("refresh_weather_bq")

PROJECT = os.environ.get("GCP_PROJECT", "citibike-pipeline-517921")
TABLE = f"{PROJECT}.raw.weather_hourly"
ARCHIVE = "https://archive-api.open-meteo.com/v1/archive"
FORECAST = "https://api.open-meteo.com/v1/forecast"
LAT, LON = 40.7128, -74.0060
FLOATS = ["temperature_2m", "apparent_temperature", "precipitation", "rain", "snowfall",
          "wind_speed_10m", "wind_gusts_10m"]
INTS = ["weather_code", "cloud_cover", "relative_humidity_2m"]


def fetch(url: str, source: str, **extra) -> list[dict]:
    params = {"latitude": LAT, "longitude": LON, "hourly": ",".join(FLOATS + INTS),
              "timezone": "GMT", **extra}
    r = requests.get(url, params=params, timeout=60,
                     headers={"User-Agent": "citibike-pipeline (portfolio project)"})
    r.raise_for_status()
    h = r.json()["hourly"]
    fetched = datetime.now(timezone.utc).isoformat()
    rows = []
    for i, t in enumerate(h["time"]):
        vals = {k: h[k][i] for k in FLOATS + INTS}
        if all(v is None for v in vals.values()):
            continue  # the archive publishes future hours as nulls
        rows.append({"observed_at_utc": t + ":00+00:00", **vals, "source": source, "_fetched_at": fetched})
    return rows


def run(days: int = 10) -> dict:
    today = date.today()
    rows = fetch(ARCHIVE, "archive", start_date=(today - timedelta(days=days)).isoformat(),
                 end_date=today.isoformat())
    rows += fetch(FORECAST, "forecast", past_days=3, forecast_days=1)
    now = datetime.now(timezone.utc)
    rows = [r for r in rows if r["observed_at_utc"] <= now.strftime("%Y-%m-%dT%H:%M:00+00:00")]
    bq = bigquery.Client(project=PROJECT, location="us-east1")
    cfg = bigquery.LoadJobConfig(schema=bq.get_table(TABLE).schema, write_disposition="WRITE_APPEND",
                                 source_format="NEWLINE_DELIMITED_JSON")
    bq.load_table_from_json(rows, TABLE, job_config=cfg).result()
    summary = {"rows": len(rows), "archive": sum(r["source"] == "archive" for r in rows),
               "forecast": sum(r["source"] == "forecast" for r in rows)}
    log.info("appended %s", summary)
    return summary


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--days", type=int, default=10)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    run(ap.parse_args(argv).days)
    return 0


if __name__ == "__main__":
    sys.exit(main())
