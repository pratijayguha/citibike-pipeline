"""Load trip and weather Parquet files into the DuckDB warehouse (raw schema).

raw.trips is replaced month by month (delete + insert) so reruns are idempotent;
raw.weather_hourly is fully replaced. Retries with backoff if another process
holds the database write lock. --db accepts a local path or md:<database>.
"""
import argparse
import time
from pathlib import Path

import duckdb


def connect(db: str, max_wait: int = 300) -> duckdb.DuckDBPyConnection:
    delay, waited = 2, 0
    while True:
        try:
            return duckdb.connect(db)
        except duckdb.IOException as e:
            if "lock" not in str(e).lower() or waited >= max_wait:
                raise
            print(f"database locked, retrying in {delay}s")
            time.sleep(delay)
            waited += delay
            delay = min(delay * 2, 30)


def load_trips(con, trips_dir: Path) -> None:
    con.execute("""CREATE TABLE IF NOT EXISTS raw.trips AS
                   SELECT *, ''::VARCHAR AS _source_month, now()::TIMESTAMP AS _loaded_at
                   FROM read_parquet(?, hive_partitioning=false) LIMIT 0""",
                [str(next(trips_dir.glob("month=*/trips.parquet")))])
    for f in sorted(trips_dir.glob("month=*/trips.parquet")):
        month = f.parent.name.split("=")[1]
        con.execute("BEGIN")
        con.execute("DELETE FROM raw.trips WHERE _source_month = ?", [month])
        con.execute("""INSERT INTO raw.trips
                       SELECT *, ?, now()::TIMESTAMP FROM read_parquet(?, hive_partitioning=false)""", [month, str(f)])
        con.execute("COMMIT")
        n = con.execute("SELECT count(*) FROM raw.trips WHERE _source_month = ?", [month]).fetchone()[0]
        print(f"raw.trips {month}: {n:,} rows")


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--db", default="data/warehouse/citibike.duckdb")
    p.add_argument("--trips", type=Path, default=Path("data/trips/parquet"))
    p.add_argument("--weather", type=Path, default=Path("data/weather/weather_hourly.parquet"))
    a = p.parse_args()
    if not a.db.startswith("md:"):
        Path(a.db).parent.mkdir(parents=True, exist_ok=True)
    con = connect(a.db)
    con.execute("CREATE SCHEMA IF NOT EXISTS raw")
    if any(a.trips.glob("month=*/trips.parquet")):
        load_trips(con, a.trips)
    if a.weather.exists():
        con.execute("CREATE OR REPLACE TABLE raw.weather_hourly AS SELECT * FROM read_parquet(?, hive_partitioning=false)",
                    [str(a.weather)])
        print("raw.weather_hourly:", con.execute("SELECT count(*) FROM raw.weather_hourly").fetchone()[0], "rows")
    con.close()


if __name__ == "__main__":
    main()
