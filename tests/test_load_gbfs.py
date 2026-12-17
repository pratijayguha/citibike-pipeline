import gzip
import json
import os
import sys
import time
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "ingest"))
import load_gbfs  # noqa: E402


def _write(path: Path, doc, truncate=False):
    path.parent.mkdir(parents=True, exist_ok=True)
    raw = gzip.compress(json.dumps(doc).encode())
    path.write_bytes(raw[: len(raw) // 2] if truncate else raw)
    old = time.time() - 60
    os.utime(path, (old, old))


def _status(n):
    return {"last_updated": 1, "ttl": 60, "version": "2.3", "data": {"stations": [
        {"station_id": f"s{i}", "num_bikes_available": 1, "num_bikes_disabled": 0,
         "num_docks_available": 2, "num_docks_disabled": 0, "is_installed": 1,
         "is_renting": 1, "is_returning": 1, "last_reported": 100,
         "vehicle_types_available": [{"vehicle_type_id": "1", "count": 1}],
         "num_ebikes_available": 0} for i in range(n)]}}


def test_load_and_idempotent(tmp_path):
    raw = tmp_path / "raw"
    _write(raw / "2026-01-01/station_status_20260101T000000Z.json.gz", _status(3))
    _write(raw / "2026-01-01/station_status_20260101T000100Z.json.gz", _status(3), truncate=True)
    _write(raw / "2026-01-01/system_alerts_20260101T000000Z.json.gz",
           {"last_updated": 1, "ttl": 60, "version": "2.3", "data": {"alerts": []}})
    db = str(tmp_path / "t.duckdb")

    s = load_gbfs.run(db, raw, None, False, workers=1)
    assert s["station_status"]["rows"] == 3 and s["station_status"]["skipped"] == 1
    assert s["system_alerts"]["files"] == 1 and s["system_alerts"]["rows"] == 0

    s2 = load_gbfs.run(db, raw, None, False, workers=1)
    assert s2["system_alerts"]["files"] == 0  # empty-alert file is in the ledger
    assert s2["station_status"]["rows"] == 0 and s2["station_status"]["skipped"] == 1  # truncated retried

    con = duckdb.connect(db, read_only=True)
    assert con.execute("select count(*) from raw.station_status").fetchone()[0] == 3
    assert con.execute("select count(*) from raw._loaded_files").fetchone()[0] == 2
    assert con.execute("select min(_snapshot_ts)::varchar from raw.station_status").fetchone()[0].startswith("2026-01-01 00:00:00")
