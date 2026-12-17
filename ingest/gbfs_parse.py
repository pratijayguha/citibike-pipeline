"""GBFS snapshot parsing shared by the DuckDB loader (load_gbfs.py) and the
BigQuery loader (load_gcs_to_bq.py): one gzipped feed file -> one Arrow table
(one row per station or alert). No database imports here, so the transform image
does not need DuckDB."""
from __future__ import annotations

import gzip
import os
import re
from datetime import datetime

import pyarrow as pa

try:
    import orjson

    def _loads(b):
        return orjson.loads(b)

    def _dumps(o) -> str:
        return orjson.dumps(o).decode()
except ImportError:  # pragma: no cover
    import json

    _loads = json.loads

    def _dumps(o) -> str:
        return json.dumps(o, separators=(",", ":"))

FEEDS = ("station_status", "station_information", "system_alerts")
FILE_RE = re.compile(r"^(station_status|station_information|system_alerts)_(\d{8}T\d{6}Z)\.json\.gz$")

I, S, B, D, J, TS = pa.int32(), pa.string(), pa.bool_(), pa.float64(), pa.string(), pa.timestamp("us")
SCHEMAS = {
    "station_status": pa.schema([
        ("station_id", S), ("num_bikes_available", I), ("num_ebikes_available", I),
        ("num_bikes_disabled", I), ("num_docks_available", I), ("num_docks_disabled", I),
        ("is_installed", I), ("is_renting", I), ("is_returning", I),
        ("last_reported", pa.int64()), ("vehicle_types_available", J),
        ("feed_last_updated", pa.int64()), ("feed_ttl", I), ("feed_version", S),
        ("_source_file", S), ("_snapshot_ts", TS)]),
    "station_information": pa.schema([
        ("station_id", S), ("name", S), ("short_name", S), ("lat", D), ("lon", D),
        ("region_id", S), ("capacity", I), ("is_charging", B), ("_extra", J),
        ("feed_last_updated", pa.int64()), ("_source_file", S), ("_snapshot_ts", TS)]),
    "system_alerts": pa.schema([
        ("alert_id", S), ("type", S), ("station_ids", J), ("summary", S), ("description", S),
        ("times", J), ("last_updated", pa.int64()), ("feed_last_updated", pa.int64()),
        ("_source_file", S), ("_snapshot_ts", TS)]),
}

INFO_KNOWN = {"station_id", "name", "short_name", "lat", "lon", "region_id", "capacity", "is_charging"}
STATUS_COLS = ["num_bikes_available", "num_ebikes_available", "num_bikes_disabled",
               "num_docks_available", "num_docks_disabled", "is_installed", "is_renting",
               "is_returning", "last_reported"]


def _json_or_none(v):
    return None if v is None else _dumps(v)


def _str_or_none(v):
    return None if v is None else str(v)


def parse_file(args):
    """Worker: returns (rel_name, feed, Arrow table | None, error | None)."""
    path, rel, feed = args
    try:
        m = FILE_RE.match(os.path.basename(path))
        snap = datetime.strptime(m.group(2), "%Y%m%dT%H%M%SZ")
        with gzip.open(path, "rb") as f:
            doc = _loads(f.read())
        data = doc["data"]
        flu, ttl, ver = doc.get("last_updated"), doc.get("ttl"), doc.get("version")
        if feed == "alerts" or feed == "system_alerts":
            rows = data.get("alerts") or []
            n = len(rows)
            cols = {
                "alert_id": [_str_or_none(r.get("alert_id")) for r in rows],
                "type": [r.get("type") for r in rows],
                "station_ids": [_json_or_none(r.get("station_ids")) for r in rows],
                "summary": [r.get("summary") for r in rows],
                "description": [r.get("description") for r in rows],
                "times": [_json_or_none(r.get("times")) for r in rows],
                "last_updated": [r.get("last_updated") for r in rows],
            }
        else:
            rows = data["stations"]
            n = len(rows)
            if feed == "station_status":
                cols = {"station_id": [r["station_id"] for r in rows]}
                for c in STATUS_COLS:
                    cols[c] = [r.get(c) for r in rows]
                cols["vehicle_types_available"] = [_json_or_none(r.get("vehicle_types_available")) for r in rows]
                cols["feed_ttl"] = [ttl] * n
                cols["feed_version"] = [ver] * n
            else:
                cols = {
                    "station_id": [r["station_id"] for r in rows],
                    "name": [r.get("name") for r in rows],
                    "short_name": [r.get("short_name") for r in rows],
                    "lat": [r.get("lat") for r in rows],
                    "lon": [r.get("lon") for r in rows],
                    "region_id": [_str_or_none(r.get("region_id")) for r in rows],
                    "capacity": [r.get("capacity") for r in rows],
                    "is_charging": [r.get("is_charging") for r in rows],
                    "_extra": [_dumps({k: v for k, v in r.items() if k not in INFO_KNOWN}) for r in rows],
                }
        cols["feed_last_updated"] = [flu] * n
        cols["_source_file"] = [rel] * n
        cols["_snapshot_ts"] = [snap] * n
        schema = SCHEMAS[feed]
        tbl = pa.table({f.name: pa.array(cols[f.name], type=f.type) for f in schema}, schema=schema)
        return rel, feed, tbl, None
    except Exception as e:  # truncated gz, bad json, missing keys, ...
        return rel, feed, None, f"{type(e).__name__}: {e}"


# Small whole-document feeds (decisions D28, D29): one row per poll, payload kept as JSON.
# Staging unpacks them; raw stays faithful to what was sent.
DOC_FEEDS = ("ebikes_at_stations", "system_information", "system_hours", "system_calendar",
             "system_regions", "system_pricing_plans", "vehicle_types")
ALL_FEEDS = FEEDS + DOC_FEEDS
ANY_FILE_RE = re.compile(r"^(" + "|".join(ALL_FEEDS) + r")_(\d{8}T\d{6}Z)\.json\.gz$")
DOC_SCHEMA = pa.schema([
    ("feed_last_updated", pa.int64()), ("feed_ttl", pa.int32()), ("feed_version", pa.string()),
    ("item_count", pa.int32()), ("payload", pa.string()),
    ("_source_file", pa.string()), ("_snapshot_ts", pa.timestamp("us"))])


def item_count(data) -> int | None:
    """Length of the document's main list (stations, plans, regions, ...), if it has one."""
    if isinstance(data, dict):
        for v in data.values():
            if isinstance(v, list):
                return len(v)
    return None


def parse_doc_file(args):
    """Worker for DOC_FEEDS: returns (rel_name, feed, one-row Arrow table | None, error | None)."""
    path, rel, feed = args
    try:
        m = ANY_FILE_RE.match(os.path.basename(path))
        snap = datetime.strptime(m.group(2), "%Y%m%dT%H%M%SZ")
        with gzip.open(path, "rb") as f:
            doc = _loads(f.read())
        data = doc["data"]
        row = {"feed_last_updated": [doc.get("last_updated")], "feed_ttl": [doc.get("ttl")],
               "feed_version": [None if doc.get("version") is None else str(doc.get("version"))],
               "item_count": [item_count(data)], "payload": [_dumps(data)],
               "_source_file": [rel], "_snapshot_ts": [snap]}
        return rel, feed, pa.table(row, schema=DOC_SCHEMA), None
    except Exception as e:
        return rel, feed, None, f"{type(e).__name__}: {e}"
