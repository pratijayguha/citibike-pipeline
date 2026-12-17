import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "poller"))
import poller  # noqa: E402


def names(ts, first=False):
    return {f for f, _ in poller.due_feeds(ts, first)}


def test_every_minute_only_status():
    assert names(datetime(2026, 12, 16, 22, 7, tzinfo=timezone.utc)) == {"station_status"}


def test_five_minutes_adds_ebikes():
    assert names(datetime(2026, 12, 16, 22, 5, tzinfo=timezone.utc)) == {"station_status", "ebikes_at_stations"}


def test_top_of_hour_polls_everything():
    due = names(datetime(2026, 12, 16, 23, 0, tzinfo=timezone.utc))
    assert due == {f for f, _, _ in poller.FEEDS}
    assert "free_bike_status" not in due  # always empty in NYC (D29)


def test_first_cycle_polls_everything():
    assert names(datetime(2026, 12, 16, 22, 7, tzinfo=timezone.utc), first=True) == {f for f, _, _ in poller.FEEDS}


def test_only_official_hosts():
    # D27: official GBFS endpoints only
    assert all(base.startswith("https://gbfs.lyft.com/gbfs/") for _, base, _ in poller.FEEDS)


def test_object_name_layout():
    ts = datetime(2026, 12, 16, 22, 5, 30, tzinfo=timezone.utc)
    assert poller.object_name("ebikes_at_stations", ts) == \
        "raw/gbfs/ebikes_at_stations/dt=2026-12-16/ebikes_at_stations_20261216T220530Z.json.gz"
