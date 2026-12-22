"""The trust record, on made-up rides: midnight, a duplicate, a missing file, a part day, a closed day, a test that didn't run."""
import datetime as dt

import duckdb
import pytest

from trust import build

RIDES = [  # ride_id, started_at, rideable_type, member_casual
    ("late", "2026-11-25 23:59:59", "classic_bike", "member"),      # the day before in New York, the next day in UTC
    ("early", "2026-11-26 00:00:00", "classic_bike", "member"),
    ("evening", "2026-11-26 21:00:00", "electric_bike", "casual"),
    ("twice", "2026-11-26 12:00:00", "electric_bike", "casual"),
    ("twice", "2026-11-26 12:00:00", "electric_bike", "casual"),
]
BY_LOCAL_DAY = "select cast(started_at as date) as metric_time__day, {} from rides group by 1, 2, 3"
CUT = "rideable_type as ride__rideable_type, member_casual as ride__member_type, count(distinct ride_id) as trips"


@pytest.fixture
def con(tmp_path):
    con = duckdb.connect()
    con.execute("create table rides (ride_id varchar, started_at timestamp, rideable_type varchar, member_casual varchar)")
    con.executemany("insert into rides values (?, ?, ?, ?)", RIDES)
    folder = tmp_path / "data/trips/parquet/month=202611"
    folder.mkdir(parents=True)
    con.execute(f"copy rides to '{folder}/trips.parquet' (format parquet)")
    return con


def test_the_second_count_uses_new_york_days_and_counts_a_ride_once(con, tmp_path):
    build.second_count(con, tmp_path)
    days = dict(con.execute("select day, sum(trips) from second_count group by 1").fetchall())
    assert days == {dt.date(2026, 11, 25): 1, dt.date(2026, 11, 26): 3}


def test_agreement(con, tmp_path):
    build.second_count(con, tmp_path)
    found = build.compare(con, BY_LOCAL_DAY.format(CUT))
    assert found == {"cells": 3, "cells_differing": 0, "largest_gap": 0}


def test_a_utc_day_is_caught_and_both_values_are_kept(con, tmp_path):
    build.second_count(con, tmp_path)
    utc = BY_LOCAL_DAY.format(CUT).replace("cast(started_at as date)", "cast(started_at + interval 5 hour as date)")
    assert build.compare(con, utc)["cells_differing"] == 4
    # a cell only one side has is a difference, not a match
    assert con.execute("select trips_main, trips_second from cells where day = date '2026-11-25'").fetchall() == [(None, 1)]


def test_a_ride_in_two_cells_stops_the_build(con, tmp_path):
    con.execute("insert into rides values ('twice', '2026-11-27 12:00:00', 'electric_bike', 'casual')")
    con.execute(f"copy rides to '{tmp_path}/data/trips/parquet/month=202611/trips.parquet' (format parquet)")
    with pytest.raises(SystemExit, match="two cells"):
        build.second_count(con, tmp_path)


def test_coverage(con):
    con.execute("create schema raw")
    con.execute("create table raw.trips as select '202611' as _source_month from rides")
    con.execute("create table fct_trips as select cast(started_at as date) as start_date_local from rides")
    day = lambda n: dt.date(2026, 11, n)      # noqa: E731
    expected = {"first_complete_day": day(25), "last_complete_day": day(28), "closed_days": {day(27): "shut"},
                "part_days": {day(24): "half"}, "files": {202611: 5, 202612: 7}}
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
