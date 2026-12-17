"""Fetch hourly NYC weather from Open-Meteo into data/weather/weather_hourly.parquet.

Uses the historical archive API for the bulk of the range and the forecast API
(past_days) to fill the most recent days the archive has not published yet.
Timestamps are UTC. Rows are deduplicated preferring 'archive' over 'forecast'.
"""
import argparse
from datetime import date, datetime, timezone
from pathlib import Path

import pandas as pd
import requests

ARCHIVE = "https://archive-api.open-meteo.com/v1/archive"
FORECAST = "https://api.open-meteo.com/v1/forecast"
VARS = ["temperature_2m", "apparent_temperature", "precipitation", "rain", "snowfall",
        "wind_speed_10m", "wind_gusts_10m", "weather_code", "cloud_cover", "relative_humidity_2m"]


def fetch(url: str, source: str, lat: float, lon: float, **extra) -> pd.DataFrame:
    params = {"latitude": lat, "longitude": lon, "hourly": ",".join(VARS),
              "timezone": "GMT", **extra}
    r = requests.get(url, params=params, timeout=120)
    r.raise_for_status()
    df = pd.DataFrame(r.json()["hourly"]).rename(columns={"time": "observed_at_utc"})
    df["observed_at_utc"] = pd.to_datetime(df["observed_at_utc"])
    df["source"] = source
    return df


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--start", default="2025-12-01")
    p.add_argument("--end", default=date.today().isoformat())
    p.add_argument("--lat", type=float, default=40.7128)
    p.add_argument("--lon", type=float, default=-74.0060)
    p.add_argument("--out", type=Path, default=Path("data/weather/weather_hourly.parquet"))
    a = p.parse_args()

    archive = fetch(ARCHIVE, "archive", a.lat, a.lon, start_date=a.start, end_date=a.end)
    forecast = fetch(FORECAST, "forecast", a.lat, a.lon, past_days=7, forecast_days=1)
    df = pd.concat([archive, forecast])
    df = df[df["observed_at_utc"] >= pd.Timestamp(a.start)]
    # archive publishes future hours as nulls; drop rows with no data at all
    df = df.dropna(subset=VARS, how="all")
    df = (df.sort_values("source")  # 'archive' < 'forecast'
            .drop_duplicates("observed_at_utc", keep="first")
            .sort_values("observed_at_utc"))
    df["_fetched_at"] = datetime.now(timezone.utc).replace(tzinfo=None)
    a.out.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(a.out, index=False)
    print(f"{len(df)} rows, {df.observed_at_utc.min()} .. {df.observed_at_utc.max()}")
    print(df.source.value_counts().to_string())


if __name__ == "__main__":
    main()
