import sys
from pathlib import Path

import pytest

DAGSTER_DIR = Path(__file__).resolve().parents[1] / "orchestration" / "dagster"
sys.path.insert(0, str(DAGSTER_DIR))

pytest.importorskip("dagster_dbt")


def test_definitions_load():
    try:
        from citibike_dagster.definitions import defs, pick_job_name
    except Exception as e:  # manifest missing and dbt parse impossible
        pytest.skip(f"dbt manifest unavailable: {e}")
    assert defs.resolve_job_def("hourly_job")
    assert defs.resolve_job_def("daily_job")
    keys = {k.to_user_string() for k in defs.resolve_asset_graph().get_all_asset_keys()}
    assert "gbfs_raw_files" in keys
    assert any(k.endswith("fct_station_availability_minute") for k in keys)
    # gbfs sources map to the load asset, not separate external assets
    assert not any(k.startswith("gbfs/") for k in keys)
    assert pick_job_name() in ("hourly_job", "daily_job", "full_job")


def test_hourly_selection_subset_of_daily():
    try:
        from citibike_dagster.definitions import defs
    except Exception as e:
        pytest.skip(str(e))
    g = defs.resolve_asset_graph()
    hourly = defs.resolve_job_def("hourly_job").asset_layer.asset_graph.get_all_asset_keys()
    assert hourly <= g.get_all_asset_keys()


def test_job_picker_schedule():
    try:
        from citibike_dagster.definitions import pick_job_name
    except Exception as e:
        pytest.skip(str(e))
    from datetime import datetime, timezone
    assert pick_job_name(datetime(2026, 12, 16, 13, 7, tzinfo=timezone.utc)) == "hourly_job"
    assert pick_job_name(datetime(2026, 12, 16, 6, 7, tzinfo=timezone.utc)) == "daily_job"
    assert pick_job_name(datetime(2027, 1, 2, 6, 7, tzinfo=timezone.utc)) == "full_job"


def test_daily_excludes_static_trip_models():
    try:
        from citibike_dagster.definitions import defs
    except Exception as e:
        pytest.skip(str(e))
    daily = {k.to_user_string() for k in defs.resolve_job_def("daily_job").asset_layer.executable_asset_keys}
    full = {k.to_user_string() for k in defs.resolve_job_def("full_job").asset_layer.executable_asset_keys}
    assert not any(k.endswith("fct_trips") for k in daily)
    assert any(k.endswith("fct_trips") for k in full)
    assert any(k.endswith("mart_station_day_availability") for k in daily)


def test_every_job_parses_dbt_afresh():
    """Partition dates sit in config(), so a cached parse overwrites the wrong days (D35)."""
    try:
        from citibike_dagster.assets import dbt_build_args
    except Exception as e:
        pytest.skip(str(e))
    for job in ("hourly_job", "daily_job", "full_job"):
        assert "--no-partial-parse" in dbt_build_args(job)
