"""Build the trust record: what each metric means, what checks it passed, and whether a second count agrees.

Run once a day, and before metric code is released. It runs the dbt tests, counts trips a second time straight from
Citi Bike's files, compares that with what MetricFlow returns, and saves:

  records.json    per metric: definition, lineage, tests, rules, owner, the second count, and the versions all this covers
  cells.parquet   every cell of the comparison, with both values
  run_results.json, manifest.json, semantic_manifest.json    dbt's own files from this run

Nothing is checked when a question is asked: readers of these files compare versions, and say so when they differ.

    python -m trust.build --db data/warehouse/citibike.duckdb --out trust_out
"""
import argparse
import datetime as dt
import hashlib
import json
import os
import re
import shutil
import subprocess
from pathlib import Path

import duckdb
import yaml

ROOT = Path(__file__).resolve().parent.parent
SECOND_SQL = ROOT / "trust/second_calc/trips.sql"
EXPECTED = ROOT / "trust/expected_files.yml"
SECOND_COUNT_CUT = ["metric_time__day", "ride__rideable_type", "ride__member_type"]
# The tables a reader is served, and the columns that decide a number.
SERVED = {
    "fct_trips": "ride_id, started_at, start_date_local, start_hour_local, ended_at_local, start_station_short_name, "
                 "end_station_short_name, rideable_type, member_type, duration_seconds, loaded_at",
    "dim_date": "*", "dim_station_current": "*", "dim_weather_hour": "*", "metricflow_time_spine": "*"}


def sha(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()[:16]


def fingerprint(con, schema: str = "main") -> str:
    """Changes when any served value changes, whatever order the rows are in."""
    parts = []
    for table, columns in SERVED.items():
        row = f"({columns})" if columns != "*" else "t"
        n, h = con.execute(f"select count(*), bit_xor(hash({row})) from {schema}.{table} as t").fetchone()
        parts.append(f"{table}:{n}:{h}")
    return sha("|".join(parts))


# ---------------------------------------------------------------- coverage

def coverage(con, expected: dict) -> dict:
    """What is loaded against what should be: missing or short files, and days without a single trip."""
    want = {str(k): v for k, v in expected["files"].items()}
    have = dict(con.execute("select _source_month, count(*) from raw.trips group by 1").fetchall())
    closed = expected.get("closed_days") or {}
    first, last = expected["first_complete_day"], expected["last_complete_day"]
    seen = {d for d, in con.execute("select distinct start_date_local from main.fct_trips").fetchall()}
    days = [first + dt.timedelta(days=i) for i in range((last - first).days + 1)]
    return {"first_day": str(first), "last_day": str(last),
            "part_days": {str(k): v for k, v in (expected.get("part_days") or {}).items()},
            "closed_days": {str(k): v for k, v in closed.items()},
            "notes": {str(k): v for k, v in (expected.get("notes") or {}).items()},
            "missing_days": [str(d) for d in days if d not in seen and d not in closed],
            "files": [{"month": m, "expected_rows": n, "loaded_rows": have.get(m, 0)}
                      for m, n in want.items() if have.get(m, 0) != n]
                     + [{"month": m, "expected_rows": 0, "loaded_rows": n} for m, n in have.items() if m not in want]}


# ---------------------------------------------------------------- the second count

def second_count(con, files_root: Path) -> None:
    """Fill the temp table second_count, and refuse if one ride falls into two cells."""
    con.execute(f"set file_search_path = '{files_root}'")
    sql = SECOND_SQL.read_text()
    con.execute(f"create or replace temp table second_count as {sql}")
    total = con.execute("select count(distinct ride_id) from read_parquet('data/trips/parquet/*/trips.parquet')").fetchone()[0]
    cells = con.execute("select coalesce(sum(trips), 0) from second_count").fetchone()[0]
    if total != cells:
        raise SystemExit(f"{cells - total} rides fall into two cells of the second count; it can't be summed")


def compare(con, main_sql: str) -> dict:
    """Outer-join both counts cell by cell into the temp table cells. A cell only one side has is a difference."""
    con.execute(f"""create or replace temp table cells as
        select coalesce(m.day, s.day) as day, coalesce(m.rideable_type, s.rideable_type) as rideable_type,
               coalesce(m.member_type, s.member_type) as member_type, m.trips as trips_main, s.trips as trips_second
        from (select cast(metric_time__day as date) as day, ride__rideable_type as rideable_type,
                     ride__member_type as member_type, cast(trips as bigint) as trips from ({main_sql})) as m
        full outer join second_count as s
            on m.day = s.day and m.rideable_type = s.rideable_type and m.member_type = s.member_type
        order by all""")
    n, bad, gap = con.execute("""
        select count(*), count(*) filter (trips_main is distinct from trips_second),
               coalesce(max(abs(coalesce(trips_main, 0) - coalesce(trips_second, 0))), 0) from cells""").fetchone()
    return {"cells": n, "cells_differing": bad, "largest_gap": int(gap)}


# ---------------------------------------------------------------- dbt's own files

def upstream(manifest: dict, start: str) -> set[str]:
    seen, todo = set(), [start]
    while todo:
        node = todo.pop()
        if node not in seen:
            seen.add(node)
            todo += manifest["parent_map"].get(node, [])
    return seen


def expected_tests(manifest: dict, nodes: set[str]) -> dict[str, dict]:
    """Every test on these nodes: generic, singular and unit. Tests on something further down are not evidence here."""
    out = {}
    for t in manifest["nodes"].values():
        if t["resource_type"] != "test":
            continue
        parents = set(t["depends_on"]["nodes"])
        if (t.get("attached_node") in nodes if t.get("attached_node") else parents and parents <= nodes):
            out[t["unique_id"]] = {"name": t["name"], "on": (t.get("attached_node") or sorted(parents)[0]).split(".")[-1],
                                   "column": t.get("column_name"), "rule": (t.get("config", {}).get("meta") or {}).get("rule")}
    for t in manifest["unit_tests"].values():
        if set(t["depends_on"]["nodes"]) & nodes:
            out[t["unique_id"]] = {"name": t["name"], "on": t["model"], "column": None, "rule": None}
    return out


def test_evidence(expected: dict[str, dict], results: dict[str, dict]) -> dict:
    """What each expected test said. One that didn't run is missing, never passed."""
    out = {"passed": 0, "failed": [], "missing": [], "rules": []}
    for uid, t in expected.items():
        r = results.get(uid)
        what = f"{t['name'].replace('_', ' ')} (on {t['on']}{'.' + t['column'] if t['column'] else ''})"
        if r is None or r["status"] in ("skipped", "error", "runtime error"):
            out["missing"].append(what)
        elif r["status"] in ("pass", "success"):
            out["passed"] += 1
        else:
            out["failed"].append(what)
        if t["rule"]:
            out["rules"].append(t["rule"])
    return out


def formula(metric: dict, measures: dict[str, dict]) -> str:
    p = metric["type_params"]
    if metric["type"] == "simple":
        m = measures[p["measure"]["name"]]
        return f"{m['agg']}({m['expr'] or m['name']})"
    if metric["type"] == "ratio":
        return f"{p['numerator']['name']} / {p['denominator']['name']}"
    return p["expr"]


def records(manifest: dict, semantic: dict, results: dict[str, dict], served: set[str]) -> dict:
    """One record per semantic model (its lineage and tests) and per metric (its meaning, and the models it uses)."""
    by_table = {n["alias"]: uid for uid, n in manifest["nodes"].items() if n["resource_type"] in ("model", "seed")}
    models, measures, model_of = {}, {}, {}
    for m in semantic["semantic_models"]:
        table = m["node_relation"]["alias"]
        if table not in served:
            continue
        nodes = upstream(manifest, by_table[table])
        time = next((d for d in m["dimensions"] if d["type"] == "time"), None)
        models[m["name"]] = {
            "table": table, "owner": ((m.get("config") or {}).get("meta") or {}).get("owner"),
            "time_column": time and (time["expr"] or time["name"]),
            "upstream": sorted(n.split(".", 2)[2] for n in nodes if n.split(".")[0] in ("model", "source", "seed", "snapshot")),
            "tests": test_evidence(expected_tests(manifest, nodes), results)}
        for x in m["measures"]:
            measures[x["name"]], model_of[x["name"]] = x, m["name"]
    metrics = {}
    for m in semantic["metrics"]:
        used = [x["name"] for x in m["type_params"]["input_measures"]]
        if all(x in measures for x in used):
            metrics[m["name"]] = {"description": m["description"], "formula": formula(m, measures),
                                  "models": sorted({model_of[x] for x in used})}
    return {"models": models, "metrics": metrics}


# ---------------------------------------------------------------- the daily run

def dbt_test(db: Path, target: Path) -> None:
    """The tests on everything the served tables come from. A failure is evidence, not a crash."""
    env = os.environ | {"DBT_TARGET": "local", "DBT_PROFILES_DIR": str(ROOT / "dbt"), "CITIBIKE_DUCKDB_PATH": str(db)}
    select = [f"+{t}" for t in SERVED]
    done = subprocess.run(["dbt", "test", "--indirect-selection", "cautious", "--target-path", str(target), "-s", *select],
                          cwd=ROOT / "dbt", env=env, capture_output=True, text=True)
    if done.returncode not in (0, 1) or not (target / "run_results.json").exists():
        raise SystemExit(done.stdout + done.stderr)


def git(*args) -> str:
    return subprocess.run(["git", "-C", str(ROOT), *args], capture_output=True, text=True, check=True).stdout


def code_version(rendered_sql: str) -> dict:
    return {"pipeline_commit": git("rev-parse", "HEAD").strip(), "uncommitted_changes": sha(d) if (d := git("diff", "HEAD")) else None,
            "metric_sql": sha(rendered_sql), "second_count_sql": sha(SECOND_SQL.read_text())}


def main() -> None:
    from trust import render      # needs MetricFlow, which CI's unit tests don't install

    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--db", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--files-root", type=Path, default=ROOT, help="the folder that holds data/trips/parquet")
    a = ap.parse_args()
    db, out = a.db.resolve(), a.out.resolve()
    target = out / "dbt"
    shutil.rmtree(target, ignore_errors=True)      # no result of an earlier run can be taken for this one's
    target.mkdir(parents=True)

    def connect():
        con = duckdb.connect(str(db), read_only=True, config={"memory_limit": "12GB"})
        con.execute("set TimeZone = 'UTC'")
        return con

    con = connect()
    before = fingerprint(con)
    con.close()
    dbt_test(db, target)
    manifest = json.loads((target / "manifest.json").read_text())
    semantic = json.loads((target / "semantic_manifest.json").read_text())
    run = json.loads((target / "run_results.json").read_text())
    results = {r["unique_id"]: r for r in run["results"]}

    con = connect()
    if fingerprint(con) != before:
        raise SystemExit("the data changed while its tests ran; run this again")
    main_sql = render.sql(render.engine(target / "semantic_manifest.json"), "trips", SECOND_COUNT_CUT)
    second_count(con, a.files_root.resolve())
    found = compare(con, main_sql)
    con.execute(f"copy cells to '{out / 'cells.parquet'}' (format parquet)")

    out_records = records(manifest, semantic, results, set(SERVED))
    rules = re.findall(r"^-- rule (R\d+: .+)$", SECOND_SQL.read_text(), re.M)
    out_records |= {
        "checked_at": dt.datetime.now(dt.UTC).isoformat(timespec="seconds"),
        "coverage": coverage(con, yaml.safe_load(EXPECTED.read_text())["trips"]),
        "second_count": {"metric": "trips", "by": ["day", "rideable_type", "member_type"], "rules": rules, **found},
        "versions": {"data": before, "dbt_invocation": run["metadata"]["invocation_id"], **code_version(main_sql)}}
    (out / "records.json").write_text(json.dumps(out_records, indent=1) + "\n")
    failed = {t for m in out_records["models"].values() for t in m["tests"]["failed"]}
    print(f"second count: {found['cells']:,} cells, {found['cells_differing']:,} differ, largest gap {found['largest_gap']:,}")
    print(f"tests failed: {sorted(failed) or 'none'}")
    if out_records["coverage"]["missing_days"] or out_records["coverage"]["files"]:
        print(f"coverage: {out_records['coverage']['missing_days']} {out_records['coverage']['files']}")


if __name__ == "__main__":
    main()
