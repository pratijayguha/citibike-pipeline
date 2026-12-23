"""Build the trust record: what each metric means, what checks it passed, and whether a second count agrees.

Run once a day, and before metric code is released. It runs the dbt tests, counts trips a second time straight from
Citi Bike's files, compares that with what MetricFlow returns, and saves:

  records.json    per metric: definition, lineage, tests, rules, owner, the second count, and the versions all this covers
  second_<table>.parquet    the second count, one file per set of cuts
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
SECOND_SQL = ROOT / "trust/second_calc"
EXPECTED = ROOT / "trust/expected_files.yml"
# The second counts: for each saved table its metrics, and per cut the column of the count and MetricFlow's name for it.
# Station names and boroughs come from the served station list on both sides, so a mistake in that list is not seen.
STARTS = ("trips", "ebike_trips", "member_trips", "valid_trips", "total_ride_minutes")
BIKE_AND_RIDER = {"rideable_type": "ride__rideable_type", "member_type": "ride__member_type"}
SECOND = {
    "by_hour": (STARTS, {"day": "metric_time__day", "start_hour": "ride__start_hour", "day_name": "start_day__day_name",
                         "is_weekend": "ride__is_weekend", **BIKE_AND_RIDER}),
    "by_station": (STARTS, {"day": "metric_time__day", "station_name": "station_short_name__station_name",
                            "borough": "station_short_name__borough", "is_round_trip": "ride__is_round_trip", **BIKE_AND_RIDER}),
    "by_route": (STARTS, {"day": "metric_time__day", "borough": "station_short_name__borough",
                          "end_borough": "end_station__end_borough", **BIKE_AND_RIDER}),
    "ends_by_station": (("trips_ended",), {"day": "metric_time__day", "station_name": "station_short_name__station_name",
                                           "borough": "station_short_name__borough"})}
SHARES = {"ebike_share": ("ebike_trips", "trips"), "member_share": ("member_trips", "trips")}      # what a share should be
MEASURED = ("total_ride_minutes", *SHARES)      # not whole numbers: the same to six digits is the same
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

def second_sql() -> str:
    return "\n".join(f.read_text() for f in sorted(SECOND_SQL.glob("*.sql")))


def second_count(con, files_root: Path) -> None:
    """Fill the temp tables second_<name>, one per entry of SECOND."""
    con.execute(f"set file_search_path = '{files_root}'")
    con.execute((SECOND_SQL / "rides.sql").read_text())
    measures = (SECOND_SQL / "measures.sql").read_text()
    stations = "(select short_name, station_name, borough from main.dim_station_current)"
    for name, (_, cuts) in SECOND.items():
        if name == "ends_by_station":
            query = f"""select end_day as day, s.station_name, s.borough, count(*) as trips_ended
                from rides left join {stations} as s on s.short_name = end_station_id group by all"""
        else:
            named = {"borough": "s.borough", "station_name": "s.station_name", "end_borough": "e.borough as end_borough"}
            columns = [named.get(c, c) for c in cuts]
            joins = f"left join {stations} as s on s.short_name = start_station_id " if "borough" in cuts else ""
            joins += f"left join {stations} as e on e.short_name = end_station_id" if "end_borough" in cuts else ""
            query = f"select {', '.join(columns)}, {measures} from rides {joins} group by all"
        con.execute(f"create or replace temp table second_{name} as {query}")


def differs(metric: str, main: str, second: str) -> str:
    """The rule for "not the same", as SQL. An unknown second value is no difference."""
    if metric in MEASURED:
        return f"({second} is not null and ({main} is null or abs({main} - {second}) > 1e-6 * abs({second})))"
    return f"({second} is not null and {main} is distinct from {second})"


def both_sides(metrics, cuts, main_sql: str, second_sql: str) -> str:
    """Both counts, group by group, as <metric>_main and <metric>_second. A group only one side has counts 0 on the other,
    or null for a share.
    main_sql and second_sql give the columns cuts and metrics. A second value stays null where the files can't give one."""
    keys = "".join(f"{c}, " for c in cuts)
    none = {m: "null" if m in SHARES else "0" for m in metrics}
    sums = ", ".join(f"coalesce(sum({m}) filter (side = 1), {none[m]}) as {m}_main, case when count(*) filter (side = 2) = 0 "
                     f"then {none[m]} else sum({m}) filter (side = 2) end as {m}_second" for m in metrics)
    listed = ", ".join(metrics)
    return f"""select {keys}{sums} from (select {keys}{listed}, 1 as side from ({main_sql})
        union all select {keys}{listed}, 2 as side from ({second_sql})) {'group by ' + ', '.join(cuts) if cuts else ''}"""


def compare(con, name: str, main_sql: str) -> dict:
    """How many cells of one table differ, per metric."""
    metrics, cuts = SECOND[name]
    renamed = ", ".join([f"{'cast(' + mf + ' as date)' if c == 'day' else mf} as {c}" for c, mf in cuts.items()] + list(metrics))
    con.execute(f"create or replace temp table cells as "
                f"{both_sides(metrics, cuts, f'select {renamed} from ({main_sql})', f'from second_{name}')}")
    counts = ", ".join(f"count(*) filter {differs(m, m + '_main', m + '_second')}" for m in metrics)
    n, *bad = con.execute(f"select count(*), {counts} from cells").fetchone()
    return {"metrics": list(metrics), "cuts": list(cuts), "cells": n, "differing": dict(zip(metrics, bad, strict=True))}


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


def main_queries(mf) -> dict[str, str]:
    """What MetricFlow gives for each table of the second count."""
    from . import render
    return {name: render.sql(mf, list(metrics), list(cuts.values())) for name, (metrics, cuts) in SECOND.items()}


def code_version(rendered_sql: str) -> dict:
    return {"pipeline_commit": git("rev-parse", "HEAD").strip(), "uncommitted_changes": sha(d) if (d := git("diff", "HEAD")) else None,
            "metric_sql": sha(rendered_sql), "second_count_sql": sha(second_sql())}


def main() -> None:
    from . import render      # needs MetricFlow, which CI's unit tests don't install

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
        con = duckdb.connect(str(db), read_only=True, config={"memory_limit": "10GB"})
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
    queries = main_queries(render.engine(target / "semantic_manifest.json"))
    second_count(con, a.files_root.resolve())
    found = {name: compare(con, name, sql) for name, sql in queries.items()}
    for name in SECOND:
        con.execute(f"copy second_{name} to '{out / f'second_{name}.parquet'}' (format parquet)")

    out_records = records(manifest, semantic, results, set(SERVED))
    rules = re.findall(r"^-- rule (R\d+: .+)$", second_sql(), re.M)
    out_records |= {
        "checked_at": dt.datetime.now(dt.UTC).isoformat(timespec="seconds"),
        "coverage": coverage(con, yaml.safe_load(EXPECTED.read_text())["trips"]),
        "second_count": {"tables": found, "rules": rules},
        "versions": {"data": before, "dbt_invocation": run["metadata"]["invocation_id"], **code_version("\n".join(queries.values()))}}
    (out / "records.json").write_text(json.dumps(out_records, indent=1) + "\n")
    failed = {t for m in out_records["models"].values() for t in m["tests"]["failed"]}
    for name, x in found.items():
        bad = {m: n for m, n in x["differing"].items() if n}
        print(f"second count {name}: {x['cells']:,} cells; differing: {bad or 'none'}")
    print(f"tests failed: {sorted(failed) or 'none'}")
    if out_records["coverage"]["missing_days"] or out_records["coverage"]["files"]:
        print(f"coverage: {out_records['coverage']['missing_days']} {out_records['coverage']['files']}")


if __name__ == "__main__":
    main()
