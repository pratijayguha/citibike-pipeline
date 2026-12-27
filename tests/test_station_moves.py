"""Matching rules of the station look back (docs/station_moves.md)."""

import sys
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "analysis"))

from station_moves import match_moves, page_status


def st(code, day, lat=40.0, lon=-74.0, name="x"):
    return {"code": code, "day": day, "lat": lat, "lon": lon, "name": name}


def test_close_and_soon_is_strong():
    m = match_moves([st("1", date(2026, 5, 1))], [st("2", date(2026, 5, 3), lat=40.0005)])
    assert [(x["old"]["code"], x["new"]["code"], x["confidence"]) for x in m] == [("1", "2", "strong")]
    assert 50 < m[0]["meters"] < 60


def test_later_or_further_is_possible():
    old = [st("1", date(2026, 5, 1))]
    assert match_moves(old, [st("2", date(2026, 6, 20))])[0]["confidence"] == "possible"
    assert match_moves(old, [st("2", date(2026, 5, 1), lat=40.0015)])[0]["confidence"] == "possible"


def test_too_far_too_late_or_too_early_is_no_match():
    old = [st("1", date(2026, 5, 1))]
    new = [st("2", date(2026, 5, 1), lat=40.003), st("3", date(2026, 9, 1)), st("4", date(2026, 4, 1))]
    assert match_moves(old, new) == []


def test_each_station_is_used_once_and_best_match_wins():
    old = [st("1", date(2026, 5, 1)), st("2", date(2026, 5, 1), lat=40.001)]
    m = match_moves(old, [st("3", date(2026, 5, 1), lat=40.0001)])
    assert [(x["old"]["code"], x["new"]["code"]) for x in m] == [("1", "3")]


def test_page_status_reads_the_service_page_wording():
    lines = ["9 Ave & W 39 St relocated to W 39 St & 9 Ave for DOT road work", "Ash St & Manhattan Ave removed for utility work"]
    assert page_status("9 Ave & W 39 St", "W 39 St & 9 Ave", lines) == "confirmed"
    assert page_status("Ash St & Manhattan Ave", "Commercial St", lines) == "old station listed"
    assert page_status("Main St", "Side St", lines) == "not found"


def test_same_name_is_confirmed_only_by_a_relocation_line():
    assert page_status("E 118 St & Park Ave", "E 118 St & Park Ave", ["E 118 St & Park Ave relocated to E 118 St & Park Ave"]) == "confirmed"
    assert page_status("E 118 St & Park Ave", "E 118 St & Park Ave", ["E 118 St & Park Ave removed for work"]) == "old station listed"


def test_page_status_ignores_the_order_of_the_streets():
    lines = ["Washington Ave & Park Pl relocated to Park Pl & Washington Ave for private construction"]
    assert page_status("Park Pl & Washington Ave", "Washington Ave & Park Pl", lines) == "confirmed"
    assert page_status("Park Pl & Washington Ave", None, lines) == "old station listed"


def test_station_codes():
    from station_moves import is_station_code

    assert is_station_code("3593.1") and is_station_code("5755.09") and is_station_code("5755.09_Pillar")
    assert not any(map(is_station_code, ["1234.56", "SYS038", "5303.06_", "Shop Morgan "]))


def test_a_station_that_is_open_again_did_not_move():
    from station_moves import stops_and_starts

    def trip(code, a, z):
        return {"code": code, "first_day": a, "last_day": z, "trips": 500, "name": code, "lat": 40.0, "lon": -74.0}

    def live(code, open_now):
        return {"code": code, "is_live": True, "open_now": open_now, "first_seen": date(2026, 12, 16), "gone": None, "name": code, "lat": 40.0, "lon": -74.0}

    trips = [trip("1111.01", date(2025, 12, 1), date(2026, 10, 1)), trip("1111.02", date(2025, 12, 1), date(2026, 10, 1)), trip("1111.03", date(2025, 12, 1), date(2026, 11, 30))]
    stopped, _, reopened = stops_and_starts(trips, [live("1111.01", True), live("1111.02", False), live("1111.03", True)])
    assert [s["code"] for s in stopped] == ["1111.02"] and [s["code"] for s in reopened] == ["1111.01"]
