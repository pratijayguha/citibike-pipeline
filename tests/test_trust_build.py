"""The trust record, on made-up rides: midnight, a duplicate, the clock changes, a missing file, a part day, a closed day, a test that didn't run."""
import datetime as dt

import duckdb
import pytest

from trust import build

RIDES = [  # month, ride_id, started_at, ended_at, bike, rider, start station, end station
    (202611, "late", "2026-11-25 23:59:59", "2026-11-26 00:10:00", "classic_bike", "member", "A", "B"),
    (202611, "early", "2026-11-26 00:00:00", "2026-11-26 00:00:30", "classic_bike", "member", "A", "A"),      # under a minute
    (202611, "evening", "2026-11-26 21:00:00", "2026-11-26 21:30:00", "electric_bike", "casual", "B", None),
    (202611, "twice", "2026-11-26 12:00:00", "2026-11-26 12:10:00", "electric_bike", "casual", "A", "A"),
    (202612, "twice", "2026-11-26 12:00:00", "2026-11-26 12:10:00", "electric_bike", "casual", "A", "B"),      # the later file
    (202611, "spring", "2026-03-08 01:50:00", "2026-03-08 03:10:00", "classic_bike", "member", "A", "B"),      # 20 minutes
    (202611, "autumn", "2026-11-01 01:50:00", "2026-11-01 01:10:00", "classic_bike", "member", "A", "B")]      # can't be known
CLASSIC, ELECTRIC = ("classic_bike", "member"), ("electric_bike", "casual")
# What a right pipeline returns by station: day, station, borough, round trip, bike, rider, then the five metrics.
MAIN = [
    ("2026-11-25", "Ash St", "Queens", False, *CLASSIC, 1, 0, 1, 1, 10.02), ("2026-11-26", "Ash St", "Queens", True, *CLASSIC, 1, 0, 1, 0, 0.5),
    ("2026-11-26", "Bay St", "Bronx", False, *ELECTRIC, 1, 1, 0, 1, 30.0), ("2026-11-26", "Ash St", "Queens", False, *ELECTRIC, 1, 1, 0, 1, 10.0),
    ("2026-03-08", "Ash St", "Queens", False, *CLASSIC, 1, 0, 1, 1, 20.0), ("2026-11-01", "Ash St", "Queens", False, *CLASSIC, 1, 0, 1, 1, 20.0)]


@pytest.fixture
def con(tmp_path):
    con = duckdb.connect()
    con.execute("create table rides_in (month bigint, ride_id varchar, started_at timestamp, ended_at timestamp, rideable_type varchar, "
                "member_casual varchar, start_station_id varchar, end_station_id varchar)")
    con.executemany("insert into rides_in values (?, ?, ?, ?, ?, ?, ?, ?)", RIDES)
    for month in (202611, 202612):
        folder = tmp_path / f"data/trips/parquet/month={month}"
        folder.mkdir(parents=True)
        con.execute(f"copy (select * exclude (month) from rides_in where month = {month}) to '{folder}/trips.parquet' (format parquet)")
    con.execute("create table dim_station_current as select * from (values ('A', 'Ash St', 'Queens'), ('B', 'Bay St', 'Bronx')) "
                "as t(short_name, station_name, borough)")
    build.second_count(con, tmp_path)
    return con


def main_sql(rows) -> str:
    metrics, cuts = build.SECOND["by_station"]
    values = ", ".join("(" + ", ".join(str(v).lower() if isinstance(v, bool) else repr(v) for v in r) + ")" for r in rows)
    return f"select * from (values {values}) as t({', '.join([*cuts.values(), *metrics])})"


def test_the_second_count_uses_new_york_days_and_counts_a_ride_once(con):
    days = dict(con.execute("select day, sum(trips) from second_by_hour where day > '2026-11-20' group by 1").fetchall())
    assert days == {dt.date(2026, 11, 25): 1, dt.date(2026, 11, 26): 3}


def test_a_ride_in_two_files_is_taken_from_the_later_one(con):
    ends = dict(con.execute("select station_name, trips_ended from second_ends_by_station where day = '2026-11-26'").fetchall())
    assert ends == {"Ash St": 1, "Bay St": 2, None: 1}


def test_a_right_pipeline_agrees_in_every_cell(con):
    found = build.compare(con, "by_station", main_sql(MAIN))
    assert found["cells"] == 6 and set(found["differing"].values()) == {0}


def test_durations_across_a_clock_change(con):
    q = "select valid_trips, total_ride_minutes from second_by_hour where day = '{}'"
    assert con.execute(q.format("2026-03-08")).fetchall() == [(1, 20.0)]
    assert con.execute(q.format("2026-11-01")).fetchall() == [(None, None)]      # unknown, not 0


def wrong(i, column, value):
    return [tuple(value if (k, c) == (i, column) else v for c, v in enumerate(r)) for k, r in enumerate(MAIN)]


@pytest.mark.parametrize("rows, metric, cells", [
    (wrong(0, 0, "2026-11-26"), "trips", 2),            # a ride on another day: both days are off
    (wrong(2, 1, "Ash St"), "trips", 2),                # a ride at another station
    (wrong(0, 9, 0), "valid_trips", 1), (wrong(0, 10, 11.02), "total_ride_minutes", 1), (MAIN[1:], "trips", 1)])
def test_a_wrong_pipeline_differs(con, rows, metric, cells):
    assert build.compare(con, "by_station", main_sql(rows))["differing"][metric] == cells


def test_coverage(con):
    con.execute("create schema raw")
    con.execute("create table raw.trips as select '202611' as _source_month from rides_in")
    con.execute("create table fct_trips as select cast(started_at as date) as start_date_local from rides_in")
    day = lambda n: dt.date(2026, 11, n)      # noqa: E731
    expected = {"first_complete_day": day(25), "last_complete_day": day(28), "closed_days": {day(27): "shut"},
                "part_days": {day(24): "half"}, "files": {202611: 7, 202612: 7}}
    c = build.coverage(con, expected)
    assert c["missing_days"] == ["2026-11-28"]      # the closed day is not a gap
    assert c["files"] == [{"month": "202612", "expected_rows": 7, "loaded_rows": 0}]
    assert c["part_days"] == {"2026-11-24": "half"} and c["closed_days"] == {"2026-11-27": "shut"}


MANIFEST = {
    "parent_map": {"model.p.fct": ["model.p.stg"], "model.p.stg": ["source.p.raw.t"], "model.p.mart": ["model.p.fct"]},
    "nodes": {
        "model.p.fct": {"resource_type": "model"},
        "test.p.unique": {"resource_type": "test", "unique_id": "test.p.unique", "name": "unique_ride", "column_name": "ride_id",
                          "attached_node": "model.p.fct", "depends_on": {"nodes": ["model.p.fct"]},
                          "config": {"meta": {"rule": "R2: once"}}},
        "test.p.down": {"resource_type": "test", "unique_id": "test.p.down", "name": "down", "attached_node": "model.p.mart",
                        "depends_on": {"nodes": ["model.p.mart", "model.p.fct"]}},
        "test.p.singular": {"resource_type": "test", "unique_id": "test.p.singular", "name": "singular",
                            "depends_on": {"nodes": ["model.p.stg", "model.p.fct"]}}},
    "unit_tests": {"unit_test.p.clock": {"unique_id": "unit_test.p.clock", "name": "clock", "model": "stg",
                                         "depends_on": {"nodes": ["model.p.stg"]}}}}


def test_expected_tests_come_from_the_whole_lineage_but_not_from_below():
    nodes = build.upstream(MANIFEST, "model.p.fct")
    assert nodes == {"model.p.fct", "model.p.stg", "source.p.raw.t"}
    assert set(build.expected_tests(MANIFEST, nodes)) == {"test.p.unique", "test.p.singular", "unit_test.p.clock"}


def test_a_test_that_did_not_run_is_missing_not_passed():
    expected = build.expected_tests(MANIFEST, build.upstream(MANIFEST, "model.p.fct"))
    found = build.test_evidence(expected, {"test.p.unique": {"status": "pass"}, "unit_test.p.clock": {"status": "fail"},
                                           "test.p.singular": {"status": "skipped"}})
    assert found == {"passed": 1, "failed": ["clock (on stg)"], "missing": ["singular (on fct)"], "rules": ["R2: once"]}


def test_the_fingerprint_sees_a_changed_value_but_not_the_order(monkeypatch):
    monkeypatch.setattr(build, "SERVED", {"t": "a, b"})
    con = duckdb.connect()

    def of(values):
        con.execute(f"create or replace table t as select * from (values {values}) as v(a, b)")
        return build.fingerprint(con)

    assert of("(1, 'x'), (2, 'y')") == of("(2, 'y'), (1, 'x')") != of("(1, 'x'), (2, 'z')")
