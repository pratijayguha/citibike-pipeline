import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ingest"))
from sync_pc_to_gcs import is_stable, object_name  # noqa: E402


def test_object_name_maps_feed_and_date():
    f = "station_status_20261216T210805Z.json.gz"
    assert object_name(f) == f"raw/gbfs/station_status/dt=2026-12-16/source=pc/{f}"


def test_object_name_other_feeds():
    f = "system_alerts_20270101T000005Z.json.gz"
    assert object_name(f) == f"raw/gbfs/system_alerts/dt=2027-01-01/source=pc/{f}"
    f = "station_information_20261216T220005Z.json.gz"
    assert object_name(f).startswith("raw/gbfs/station_information/dt=2026-12-16/")


def test_object_name_ignores_non_collector_files():
    assert object_name("station_information.done") is None
    assert object_name("notes.txt") is None


def test_is_stable():
    assert not is_stable(mtime=995, now=1000)
    assert is_stable(mtime=990, now=1000)
    assert is_stable(mtime=0, now=1000)
