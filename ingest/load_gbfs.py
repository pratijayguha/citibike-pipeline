#!/usr/bin/env python
"""Idempotent incremental loader: GBFS gz snapshots -> DuckDB / MotherDuck raw.* tables.

Design: docs/decisions.md D3. Files are parsed in worker processes into Arrow
tables, then inserted with plain SQL together with their ledger rows in one
transaction per batch, so a crash never leaves rows without a ledger entry.
Only plain DuckDB SQL is used, so `--db md:citibike` works unchanged.
"""
from __future__ import annotations

import argparse
import logging
import os
import sys
import time
from concurrent.futures import ProcessPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import pyarrow as pa

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from gbfs_parse import FEEDS, FILE_RE, SCHEMAS, parse_file  # noqa: E402,F401

log = logging.getLogger("load_gbfs")

MIN_AGE_S = 10
BATCH_FILES = 400
LOCK_RETRY_TOTAL_S = 300

DDL = [
    "CREATE SCHEMA IF NOT EXISTS raw",
    """CREATE TABLE IF NOT EXISTS raw.station_status (
        station_id VARCHAR, num_bikes_available INTEGER, num_ebikes_available INTEGER,
        num_bikes_disabled INTEGER, num_docks_available INTEGER, num_docks_disabled INTEGER,
        is_installed INTEGER, is_renting INTEGER, is_returning INTEGER,
        last_reported BIGINT, vehicle_types_available JSON,
        feed_last_updated BIGINT, feed_ttl INTEGER, feed_version VARCHAR,
        _source_file VARCHAR, _snapshot_ts TIMESTAMP, _loaded_at TIMESTAMP)""",
    """CREATE TABLE IF NOT EXISTS raw.station_information (
        station_id VARCHAR, name VARCHAR, short_name VARCHAR, lat DOUBLE, lon DOUBLE,
        region_id VARCHAR, capacity INTEGER, is_charging BOOLEAN, _extra JSON,
        feed_last_updated BIGINT,
        _source_file VARCHAR, _snapshot_ts TIMESTAMP, _loaded_at TIMESTAMP)""",
    """CREATE TABLE IF NOT EXISTS raw.system_alerts (
        alert_id VARCHAR, type VARCHAR, station_ids JSON, summary VARCHAR, description VARCHAR,
        times JSON, last_updated BIGINT, feed_last_updated BIGINT,
        _source_file VARCHAR, _snapshot_ts TIMESTAMP, _loaded_at TIMESTAMP)""",
    """CREATE TABLE IF NOT EXISTS raw._loaded_files (
        file_name VARCHAR, feed_type VARCHAR, row_count BIGINT, loaded_at TIMESTAMP)""",
]

def is_lock_error(e: Exception) -> bool:
    msg = str(e).lower()
    return any(s in msg for s in ("lock", "conflict", "could not set", "being used by another process"))


def with_retry(fn, what: str):
    """Retry on DuckDB lock/conflict errors with exponential backoff for up to 5 min."""
    start, delay = time.monotonic(), 1.0
    while True:
        try:
            return fn()
        except duckdb.Error as e:
            if not is_lock_error(e) or time.monotonic() - start + delay > LOCK_RETRY_TOTAL_S:
                raise
            log.warning("%s: database busy (%s); retrying in %.0fs", what, str(e).splitlines()[0][:120], delay)
            time.sleep(delay)
            delay = min(delay * 2, 30)


def connect(db: str, read_only: bool = False):
    def _c():
        con = duckdb.connect(db, read_only=read_only) if not db.startswith("md:") else duckdb.connect(db)
        return con
    return with_retry(_c, "connect")


def discover(raw_dir: Path, since: str | None):
    now = time.time()
    out = []
    for day in sorted(p for p in raw_dir.iterdir() if p.is_dir()):
        if since and day.name < since:
            continue
        for p in sorted(day.iterdir()):
            m = FILE_RE.match(p.name)
            if not m:
                continue
            try:
                if now - p.stat().st_mtime < MIN_AGE_S:
                    log.warning("skipping %s: modified <%ds ago (still being written?)", p.name, MIN_AGE_S)
                    continue
            except FileNotFoundError:
                continue
            out.append((str(p), f"{day.name}/{p.name}", m.group(1)))
    return out


def load_batch(con, feed: str, tables: list[pa.Table], ledger: list[tuple]):
    big = pa.concat_tables(tables) if tables else SCHEMAS[feed].empty_table()
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    names = [f.name for f in SCHEMAS[feed]]
    cols = ", ".join(names)

    def _do():
        con.execute("BEGIN")
        try:
            con.register("_batch", big)
            con.execute(f"INSERT INTO raw.{feed} ({cols}, _loaded_at) SELECT {cols}, ? FROM _batch", [now])
            con.unregister("_batch")
            con.executemany("INSERT INTO raw._loaded_files VALUES (?, ?, ?, ?)",
                            [(n, feed, c, now) for n, c in ledger])
            con.execute("COMMIT")
        except Exception:
            try:
                con.execute("ROLLBACK")
            except duckdb.Error:
                pass
            raise
    with_retry(_do, f"insert {feed}")
    return big.num_rows


def run(db: str, raw_dir: Path, since: str | None, dry_run: bool, workers: int | None = None) -> dict:
    files = discover(raw_dir, since)
    is_local = not db.startswith("md:")
    if dry_run and is_local and not Path(db).exists():
        con, loaded = None, set()
    else:
        if is_local:
            Path(db).parent.mkdir(parents=True, exist_ok=True)
        con = connect(db, read_only=dry_run and is_local)
        if not dry_run:
            for stmt in DDL:
                with_retry(lambda s=stmt: con.execute(s), "ddl")
        try:
            loaded = {r[0] for r in con.execute("SELECT file_name FROM raw._loaded_files").fetchall()}
        except duckdb.CatalogException:
            loaded = set()
    new = [f for f in files if f[1] not in loaded]
    workers = workers or min(8, os.cpu_count() or 1)
    summary = {}
    for feed in FEEDS:
        todo = [f for f in new if f[2] == feed]
        rows = nfiles = bad = 0
        if dry_run:
            summary[feed] = dict(files=len(todo), rows=0, skipped=0, seen=len([f for f in files if f[2] == feed]))
            continue
        for i in range(0, len(todo), BATCH_FILES):
            chunk = todo[i:i + BATCH_FILES]
            if workers > 1 and len(chunk) > 4:
                with ProcessPoolExecutor(workers) as ex:
                    results = list(ex.map(parse_file, chunk, chunksize=8))
            else:
                results = [parse_file(c) for c in chunk]
            tables, ledger = [], []
            for rel, _, tbl, err in results:
                if err:
                    bad += 1
                    log.warning("skipping %s: %s", rel, err)
                    continue
                tables.append(tbl)
                ledger.append((rel, tbl.num_rows))
            if ledger:
                rows += load_batch(con, feed, tables, ledger)
                nfiles += len(ledger)
        summary[feed] = dict(files=nfiles, rows=rows, skipped=bad,
                             seen=len([f for f in files if f[2] == feed]))
    if con is not None:
        con.close()
    return summary


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--db", default="data/warehouse/citibike.duckdb")
    ap.add_argument("--raw-dir", default="data/raw")
    ap.add_argument("--since", help="only load day folders >= YYYY-MM-DD")
    ap.add_argument("--dry-run", action="store_true", help="report new files, write nothing")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    t0 = time.monotonic()
    s = run(args.db, Path(args.raw_dir), args.since, args.dry_run)
    tag = "[dry-run] " if args.dry_run else ""
    for feed, d in s.items():
        print(f"{tag}{feed}: {d['files']} new files, {d['rows']} rows loaded, "
              f"{d['skipped']} skipped (bad), {d['seen']} files seen")
    print(f"{tag}done in {time.monotonic() - t0:.1f}s")
    return 0


if __name__ == "__main__":
    sys.exit(main())
