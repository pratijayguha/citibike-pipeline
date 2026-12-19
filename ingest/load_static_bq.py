#!/usr/bin/env python
"""Load static Citi Bike trip history and hourly weather into BigQuery dataset `raw`.

Free batch load jobs from local Parquet (no streaming, no INSERT queries).
- raw.trips: partitioned by MONTH(started_at) (a DATETIME of NYC wall-clock time),
  clustered by station ids. Each unit of work is one *started-at* month P: it is
  rebuilt from file month=P plus file month=P+1, because monthly files contain a
  few rides that started late the previous month. The partition is replaced
  atomically via `raw.trips$YYYYMM` + WRITE_TRUNCATE, then a ledger row is appended.
- raw._loaded_static: ledger; a month with an unchanged row count is skipped.
- raw.weather_hourly: full WRITE_TRUNCATE replace.
Credentials come from GOOGLE_APPLICATION_CREDENTIALS.
"""
from __future__ import annotations

import argparse
import re
import tempfile
from datetime import datetime, timezone
from pathlib import Path

import duckdb
from google.cloud import bigquery

ROOT = Path(__file__).resolve().parent.parent
TRIPS_GLOB = ROOT / "data/trips/parquet/month={m}/trips.parquet"
WEATHER = ROOT / "data/weather/weather_hourly.parquet"
TMP = Path(tempfile.gettempdir()) / "citibike-pipeline"
PROJECT, LOCATION, DS = "citibike-pipeline-517921", "us-east1", "raw"
SF = bigquery.SchemaField
TRIP_SCHEMA = [
    SF("ride_id", "STRING", description="Citi Bike ride identifier"),
    SF("rideable_type", "STRING", description="Bike type (classic_bike, electric_bike, ...)"),
    SF("started_at", "DATETIME", description="Trip start, NYC local wall-clock time"),
    SF("ended_at", "DATETIME", description="Trip end, NYC local wall-clock time"),
    SF("start_station_name", "STRING", description="Start station name"),
    SF("start_station_id", "STRING", description="Start station id"),
    SF("end_station_name", "STRING", description="End station name"),
    SF("end_station_id", "STRING", description="End station id"),
    SF("start_lat", "FLOAT64", description="Start latitude"),
    SF("start_lng", "FLOAT64", description="Start longitude"),
    SF("end_lat", "FLOAT64", description="End latitude"),
    SF("end_lng", "FLOAT64", description="End longitude"),
    SF("member_casual", "STRING", description="Rider type: member or casual"),
    SF("_source_file", "STRING", description="Source zip/csv file name"),
    SF("_source_month", "STRING", description="YYYYMM of the monthly source file"),
    SF("_loaded_at", "TIMESTAMP", description="UTC time this row was loaded"),
]
WEATHER_SCHEMA = [
    SF("observed_at_utc", "TIMESTAMP", description="Observation hour, UTC"),
    *[SF(c, "FLOAT64") for c in ("temperature_2m", "apparent_temperature", "precipitation",
                                 "rain", "snowfall", "wind_speed_10m", "wind_gusts_10m")],
    *[SF(c, "INT64") for c in ("weather_code", "cloud_cover", "relative_humidity_2m")],
    SF("source", "STRING"),
    SF("_fetched_at", "TIMESTAMP", description="UTC time the data was fetched"),
]
LEDGER_SCHEMA = [SF("source", "STRING"), SF("month", "STRING"),
                 SF("row_count", "INT64"), SF("loaded_at", "TIMESTAMP")]


def parse_months(arg: str | None, available: list[str]) -> list[str]:
    """Validate a comma list of YYYYMM; None means all `available`."""
    if not arg:
        return sorted(available)
    months = [m.strip() for m in arg.split(",") if m.strip()]
    bad = [m for m in months if not re.fullmatch(r"20\d{2}(0[1-9]|1[0-2])", m)]
    if bad:
        raise ValueError(f"bad month(s): {bad}")
    return sorted(set(months))


def prev_month(m: str) -> str:
    y, mo = int(m[:4]), int(m[4:])
    return f"{y - 1}12" if mo == 1 else f"{y}{mo - 1:02d}"


def next_month(m: str) -> str:
    y, mo = int(m[:4]), int(m[4:])
    return f"{y + 1}01" if mo == 12 else f"{y}{mo + 1:02d}"


def should_load(ledger: dict[str, int], month: str, row_count: int, force: bool) -> bool:
    return force or ledger.get(month) != row_count


def month_files(m: str) -> list[str]:
    """Source files that can hold rides starting in month m: files m and m+1."""
    return [str(p) for p in (Path(str(TRIPS_GLOB).format(m=x)) for x in (m, next_month(m)))
            if p.exists()]


def trips_query(files: list[str], m: str) -> str:
    cols = ", ".join(f.name for f in TRIP_SCHEMA[:13])
    return (f"SELECT {cols}, _source_file, CAST(month AS VARCHAR) AS _source_month, "
            f"now() AS _loaded_at FROM read_parquet({files!r}, union_by_name=true) "
            f"WHERE strftime(started_at, '%Y%m') = '{m}'")


def run_load(client, path, dest, config):
    with open(path, "rb") as fh:
        client.load_table_from_file(fh, dest, job_config=config, location=LOCATION).result()


def read_ledger(client) -> dict[str, int]:
    rows = sorted(client.list_rows(f"{PROJECT}.{DS}._loaded_static"), key=lambda r: r.loaded_at)
    return {r.month: r.row_count for r in rows if r.source == "trips"}


def load_trips(client, months: list[str] | None, force: bool) -> None:
    table = f"{PROJECT}.{DS}.trips"
    t = bigquery.Table(table, schema=TRIP_SCHEMA)
    t.time_partitioning = bigquery.TimePartitioning(type_=bigquery.TimePartitioningType.MONTH,
                                                    field="started_at")
    t.clustering_fields = ["start_station_id", "end_station_id"]
    client.create_table(t, exists_ok=True)
    client.create_table(bigquery.Table(f"{PROJECT}.{DS}._loaded_static", schema=LEDGER_SCHEMA),
                        exists_ok=True)
    file_months = sorted(p.parent.name.split("=")[1] for p in
                         ROOT.glob("data/trips/parquet/month=*/trips.parquet"))
    all_parts = sorted(set(file_months) | {prev_month(m) for m in file_months})
    ledger = read_ledger(client)
    con = duckdb.connect()
    for m in parse_months(",".join(months) if months else None, all_parts):
        query = trips_query(month_files(m), m)
        expected = con.sql(f"SELECT count(*) FROM ({query})").fetchall()[0][0]
        if not should_load(ledger, m, expected, force):
            print(f"trips {m}: skipped (ledger has {expected} rows)")
            continue
        tmp = TMP / f"trips_{m}.parquet"
        con.sql(f"COPY ({query}) TO '{tmp}' (FORMAT parquet, COMPRESSION zstd)")
        cfg = bigquery.LoadJobConfig(source_format="PARQUET", schema=TRIP_SCHEMA,
                                     write_disposition="WRITE_TRUNCATE")
        run_load(client, tmp, f"{table}${m}", cfg)
        got = list(client.query(
            f"SELECT COUNT(*) n FROM `{table}` WHERE DATE_TRUNC(DATE(started_at), MONTH) = "
            f"DATE '{m[:4]}-{m[4:]}-01'", job_config=bigquery.QueryJobConfig(
                maximum_bytes_billed=2 * 1024**3), location=LOCATION).result())[0].n
        if got != expected:
            raise RuntimeError(f"trips {m}: BigQuery has {got}, parquet has {expected}")
        client.load_table_from_json(
            [{"source": "trips", "month": m, "row_count": got,
              "loaded_at": datetime.now(timezone.utc).isoformat()}],
            f"{PROJECT}.{DS}._loaded_static",
            job_config=bigquery.LoadJobConfig(write_disposition="WRITE_APPEND",
                                              schema=LEDGER_SCHEMA), location=LOCATION).result()
        tmp.unlink()
        print(f"trips {m}: loaded {got} rows (parquet {expected})")


def load_weather(client) -> None:
    tmp = TMP / "weather.parquet"
    duckdb.sql(f"COPY (SELECT * REPLACE (observed_at_utc AT TIME ZONE 'UTC' AS observed_at_utc, "
               f"_fetched_at AT TIME ZONE 'UTC' AS _fetched_at) FROM '{WEATHER}') "
               f"TO '{tmp}' (FORMAT parquet)")
    cfg = bigquery.LoadJobConfig(source_format="PARQUET", schema=WEATHER_SCHEMA,
                                 write_disposition="WRITE_TRUNCATE")
    run_load(client, tmp, f"{PROJECT}.{DS}.weather_hourly", cfg)
    n = client.get_table(f"{PROJECT}.{DS}.weather_hourly").num_rows
    tmp.unlink()
    print(f"weather_hourly: replaced, {n} rows")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--months", help="comma list of YYYYMM (started-at months), default all")
    ap.add_argument("--force", action="store_true", help="reload even if in ledger")
    ap.add_argument("--skip-trips", action="store_true")
    ap.add_argument("--skip-weather", action="store_true")
    a = ap.parse_args()
    TMP.mkdir(parents=True, exist_ok=True)
    client = bigquery.Client(project=PROJECT, location=LOCATION)
    if not a.skip_trips:
        load_trips(client, a.months.split(",") if a.months else None, a.force)
    if not a.skip_weather:
        load_weather(client)


if __name__ == "__main__":
    main()
