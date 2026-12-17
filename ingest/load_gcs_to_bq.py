#!/usr/bin/env python
"""Incremental, idempotent loader: GCS raw GBFS files -> BigQuery raw.* tables.

Design (decisions D3, D9): GCS is the system of record. Each run lists the
`dt=` folders of the last few days, skips files already in the ledger
`raw._loaded_files`, parses the rest into Arrow (same flattening as the local
DuckDB loader, `gbfs_parse.parse_file`), and appends them with free batch load
jobs. A ledger row is appended only after its data load succeeded. A crash
between the two loads can, at worst, load a file twice; staging dedupes on
(_source_file, station_id), so a repeat is harmless.

    python ingest/load_gcs_to_bq.py                 # last 2 days of folders
    python ingest/load_gcs_to_bq.py --since 2026-12-16
"""
from __future__ import annotations

import argparse
import io
import logging
import os
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from google.cloud import bigquery, storage

sys.path.insert(0, str(Path(__file__).resolve().parent))
from gbfs_parse import ALL_FEEDS, ANY_FILE_RE, DOC_FEEDS, parse_doc_file, parse_file  # noqa: E402

log = logging.getLogger("load_gcs_to_bq")

PROJECT = os.environ.get("GCP_PROJECT", "citibike-pipeline-517921")
BUCKET = os.environ.get("GCS_BUCKET", "citibike-raw-landing-dump")
DATASET = os.environ.get("RAW_DATASET", "raw")
LOCATION = "us-east1"
CHUNK_FILES = 120          # ~300k status rows per load job; keeps memory well under 300 MB

S, I64, F64, B, TS, D = "STRING", "INT64", "FLOAT64", "BOOL", "TIMESTAMP", "DATE"


def _f(name, typ, desc=""):
    return bigquery.SchemaField(name, typ, description=desc)


COMMON = [_f("_source_file", S, "GCS object name the row came from"),
          _f("_snapshot_ts", TS, "UTC poll time, from the file name"),
          _f("_loaded_at", TS, "When this loader appended the row")]
BQ_SCHEMAS = {
    "station_status": [
        _f("station_id", S), _f("num_bikes_available", I64), _f("num_ebikes_available", I64),
        _f("num_bikes_disabled", I64), _f("num_docks_available", I64), _f("num_docks_disabled", I64),
        _f("is_installed", I64, "0/1 as sent"), _f("is_renting", I64, "0/1 as sent"),
        _f("is_returning", I64, "0/1 as sent"), _f("last_reported", I64, "epoch seconds"),
        _f("vehicle_types_available", S, "JSON array as sent"),
        _f("feed_last_updated", I64, "epoch seconds"), _f("feed_ttl", I64), _f("feed_version", S),
    ] + COMMON,
    "station_information": [
        _f("station_id", S), _f("name", S), _f("short_name", S, "Matches trip data station ids"),
        _f("lat", F64), _f("lon", F64), _f("region_id", S), _f("capacity", I64),
        _f("is_charging", B), _f("_extra", S, "JSON of fields not mapped to columns"),
        _f("feed_last_updated", I64),
    ] + COMMON,
    "system_alerts": [
        _f("alert_id", S), _f("type", S), _f("station_ids", S, "JSON array"), _f("summary", S),
        _f("description", S), _f("times", S, "JSON array"), _f("last_updated", I64),
        _f("feed_last_updated", I64),
    ] + COMMON,
}
DOC_BQ_SCHEMA = [
    _f("feed_last_updated", I64, "epoch seconds"), _f("feed_ttl", I64), _f("feed_version", S),
    _f("item_count", I64, "Length of the document's main list (stations, plans, ...)"),
    _f("payload", S, "The feed's `data` object as JSON, unchanged"),
] + COMMON
for _feed in DOC_FEEDS:
    BQ_SCHEMAS[_feed] = DOC_BQ_SCHEMA

LEDGER_SCHEMA = [_f("file_name", S), _f("feed_type", S), _f("file_date", D),
                 _f("row_count", I64), _f("loaded_at", TS)]


def ensure_tables(bq: bigquery.Client):
    for feed, schema in BQ_SCHEMAS.items():
        t = bigquery.Table(f"{PROJECT}.{DATASET}.{feed}", schema=schema)
        t.time_partitioning = bigquery.TimePartitioning(field="_snapshot_ts", type_="DAY")
        # Cluster on _loaded_at: dbt's incremental watermark is _loaded_at, so hourly runs
        # read only newly loaded blocks, and late files (PC backup feed) are still picked up.
        has_station = any(f.name == "station_id" for f in schema)
        t.clustering_fields = ["_loaded_at", "station_id"] if has_station else ["_loaded_at"]
        t.description = (f"GBFS {feed}, one row per poll; payload kept as JSON. Loaded from GCS."
                         if feed in DOC_FEEDS else
                         f"GBFS {feed}, one row per station (or alert) per poll. Loaded from GCS.")
        bq.create_table(t, exists_ok=True)
    t = bigquery.Table(f"{PROJECT}.{DATASET}._loaded_files", schema=LEDGER_SCHEMA)
    t.time_partitioning = bigquery.TimePartitioning(field="file_date", type_="DAY")
    t.description = "Load ledger: one row per GCS file loaded into raw.*"
    bq.create_table(t, exists_ok=True)


def list_new(gcs: storage.Client, bq: bigquery.Client, since: date, until: date) -> dict[str, list]:
    done = {r.file_name for r in bq.query(
        f"SELECT file_name FROM `{PROJECT}.{DATASET}._loaded_files` WHERE file_date >= @d",
        job_config=bigquery.QueryJobConfig(query_parameters=[
            bigquery.ScalarQueryParameter("d", "DATE", since)]),
        location=LOCATION).result()}
    cutoff = datetime.now(timezone.utc) - timedelta(seconds=10)
    out: dict[str, list] = {f: [] for f in ALL_FEEDS}
    d = since
    while d <= until:
        for feed in ALL_FEEDS:
            for b in gcs.list_blobs(BUCKET, prefix=f"raw/gbfs/{feed}/dt={d:%Y-%m-%d}/"):
                if b.name not in done and ANY_FILE_RE.match(b.name.rsplit("/", 1)[-1]) and b.updated < cutoff:
                    out[feed].append(b.name)
        d += timedelta(days=1)
    return out


def _download(bucket, name: str, tmp: Path) -> Path:
    p = tmp / name  # full path: both feeds can have a file for the same second
    p.parent.mkdir(parents=True, exist_ok=True)
    bucket.blob(name).download_to_filename(str(p))
    return p


def load_chunk(bq, bucket, feed: str, names: list[str], tmp: Path) -> tuple[int, int, int]:
    with ThreadPoolExecutor(8) as ex:
        paths = list(ex.map(lambda n: _download(bucket, n, tmp), names))
    tables, ledger, bad = [], [], 0
    for name, p in zip(names, paths):
        parser = parse_doc_file if feed in DOC_FEEDS else parse_file
        _, _, tbl, err = parser((str(p), name, feed))
        p.unlink(missing_ok=True)
        if err:
            bad += 1
            log.warning("skip %s: %s", name, err)
            continue
        tables.append(tbl)
        ledger.append(name)
    if not ledger:
        return 0, 0, bad
    now = datetime.now(timezone.utc)
    big = pa.concat_tables(tables)
    big = big.append_column("_loaded_at", pa.array([now] * big.num_rows, pa.timestamp("us", tz="UTC")))
    buf = io.BytesIO()
    pq.write_table(big, buf)
    buf.seek(0)
    cfg = bigquery.LoadJobConfig(source_format="PARQUET", write_disposition="WRITE_APPEND",
                                 schema=BQ_SCHEMAS[feed], labels={"pipeline": "gbfs_raw_load"})
    bq.load_table_from_file(buf, f"{PROJECT}.{DATASET}.{feed}", job_config=cfg, location=LOCATION).result()
    counts = {}
    for t, n in zip(tables, ledger):
        counts[n] = t.num_rows
    rows = [{"file_name": n, "feed_type": feed,
             "file_date": n.split("/dt=")[1][:10], "row_count": counts[n],
             "loaded_at": now.isoformat()} for n in ledger]
    bq.load_table_from_json(rows, f"{PROJECT}.{DATASET}._loaded_files", location=LOCATION,
                            job_config=bigquery.LoadJobConfig(schema=LEDGER_SCHEMA,
                                                              write_disposition="WRITE_APPEND")).result()
    return len(ledger), big.num_rows, bad


def run(since: date | None = None, days: int = 2) -> dict:
    bq = bigquery.Client(project=PROJECT, location=LOCATION)
    gcs = storage.Client(project=PROJECT)
    bucket = gcs.bucket(BUCKET)
    until = datetime.now(timezone.utc).date()
    since = since or until - timedelta(days=days - 1)
    ensure_tables(bq)
    new = list_new(gcs, bq, since, until)
    summary = {}
    with tempfile.TemporaryDirectory() as tmpd:
        for feed in ALL_FEEDS:
            names = sorted(new[feed])
            files = rows = bad = 0
            for i in range(0, len(names), CHUNK_FILES):
                f, r, b = load_chunk(bq, bucket, feed, names[i:i + CHUNK_FILES], Path(tmpd))
                files, rows, bad = files + f, rows + r, bad + b
            summary[feed] = {"files": files, "rows": rows, "bad_files": bad}
            log.info("%s: %d files, %d rows loaded, %d bad files skipped", feed, files, rows, bad)
    return summary


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--since", type=date.fromisoformat, help="first dt= folder to scan (YYYY-MM-DD)")
    ap.add_argument("--days", type=int, default=2, help="dt= folders to scan when --since is absent")
    a = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    t0 = time.monotonic()
    run(a.since, a.days)
    log.info("done in %.1fs", time.monotonic() - t0)
    return 0


if __name__ == "__main__":
    sys.exit(main())
