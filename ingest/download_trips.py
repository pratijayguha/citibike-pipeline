"""Download NYC Citi Bike monthly trip zips and convert each month to Parquet.

Zips land in data/trips/zips/, Parquet in data/trips/parquet/month=YYYYMM/trips.parquet.
Idempotent: months with an existing Parquet file are skipped; partial downloads resume.
"""
import argparse
import shutil
import tempfile
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import duckdb
import requests

URL = "https://s3.amazonaws.com/tripdata/{month}-citibike-tripdata.zip"
COLUMNS = {
    "ride_id": "VARCHAR", "rideable_type": "VARCHAR",
    "started_at": "TIMESTAMP", "ended_at": "TIMESTAMP",
    "start_station_name": "VARCHAR", "start_station_id": "VARCHAR",
    "end_station_name": "VARCHAR", "end_station_id": "VARCHAR",
    "start_lat": "DOUBLE", "start_lng": "DOUBLE",
    "end_lat": "DOUBLE", "end_lng": "DOUBLE", "member_casual": "VARCHAR",
}


def months(start: str, end: str):
    y, m = int(start[:4]), int(start[4:])
    while f"{y}{m:02d}" <= end:
        yield f"{y}{m:02d}"
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)


def download(month: str, zip_dir: Path, retries: int = 6) -> Path:
    dest = zip_dir / f"{month}-citibike-tripdata.zip"
    for attempt in range(retries):
        try:
            have = dest.stat().st_size if dest.exists() else 0
            headers = {"Range": f"bytes={have}-"} if have else {}
            with requests.get(URL.format(month=month), headers=headers, stream=True, timeout=60) as r:
                if r.status_code == 416:  # already complete
                    return dest
                r.raise_for_status()
                mode = "ab" if r.status_code == 206 else "wb"
                with open(dest, mode) as f:
                    for chunk in r.iter_content(1 << 20):
                        f.write(chunk)
            if zipfile.is_zipfile(dest):
                return dest
            dest.unlink()
        except (requests.RequestException, OSError) as e:
            print(f"{month}: attempt {attempt + 1} failed: {e}")
        time.sleep(2 ** attempt)
    raise RuntimeError(f"could not download {month}")


def convert(month: str, zip_path: Path, parquet_root: Path) -> None:
    out = parquet_root / f"month={month}" / "trips.parquet"
    out.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=parquet_root) as tmp:
        with zipfile.ZipFile(zip_path) as z:
            for name in z.namelist():
                if name.endswith(".csv") and "__MACOSX" not in name:
                    # flatten nested folders; the flattened name becomes _source_file
                    target = Path(tmp) / name.replace("/", "__")
                    with z.open(name) as src, open(target, "wb") as dst:
                        shutil.copyfileobj(src, dst)
        con = duckdb.connect()
        cols = ", ".join(f"'{k}': '{v}'" for k, v in COLUMNS.items())
        tmp_out = out.with_suffix(".tmp")
        con.execute(f"""
            COPY (
              SELECT * EXCLUDE (filename),
                     regexp_replace(filename, '^.*/', '') AS _source_file
              FROM read_csv('{tmp}/*.csv', header=true, columns={{{cols}}},
                            filename=true, union_by_name=true)
            ) TO '{tmp_out}' (FORMAT parquet, COMPRESSION zstd)""")
        tmp_out.rename(out)
    print(f"{month}: converted")


def process(month: str, zip_dir: Path, parquet_root: Path) -> None:
    if (parquet_root / f"month={month}" / "trips.parquet").exists():
        print(f"{month}: already converted")
        return
    convert(month, download(month, zip_dir), parquet_root)


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--start", default="202512")
    p.add_argument("--end", default="202611")
    p.add_argument("--out", type=Path, default=Path("data/trips"))
    p.add_argument("--workers", type=int, default=3)
    a = p.parse_args()
    zips, pq = a.out / "zips", a.out / "parquet"
    zips.mkdir(parents=True, exist_ok=True)
    pq.mkdir(parents=True, exist_ok=True)
    with ThreadPoolExecutor(a.workers) as ex:
        for f in [ex.submit(process, m, zips, pq) for m in months(a.start, a.end)]:
            f.result()


if __name__ == "__main__":
    main()
