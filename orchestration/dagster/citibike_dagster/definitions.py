from __future__ import annotations

import os
import sys
from datetime import datetime, timezone

from dagster import AssetSelection, Definitions, define_asset_job
from dagster_dbt import DbtCliResource, build_dbt_asset_selection



from .assets import (citibike_dbt_assets, every_feed_fresh, files_loaded_recently, gbfs_raw_files,
                     weather_hourly_raw,
                     poll_coverage_last_hour)
from .project import dbt_project


def _dbt_executable() -> str:
    """dbt next to this interpreter (venv or image), else whatever is on PATH."""
    candidate = os.path.join(os.path.dirname(sys.executable), "dbt")
    return candidate if os.path.exists(candidate) else "dbt"


_ingest = AssetSelection.assets(gbfs_raw_files) | AssetSelection.checks_for_assets(gbfs_raw_files)

# Hourly: the incremental path only (tag:hourly and everything upstream), WITHOUT dbt tests.
# Tests on the minute fact read days of it; run hourly they would cost ~700 GB/month of
# BigQuery scans. They run in the daily build instead; hourly health comes from the two
# cheap ledger checks on gbfs_raw_files (decision D15, D24).
_hourly_dbt = build_dbt_asset_selection([citibike_dbt_assets], dbt_select="+tag:hourly").without_checks()
hourly_job = define_asset_job(
    "hourly_job", selection=_ingest | _hourly_dbt)
# Daily: everything except the trip-history models (tag:static), which change only when a
# month of trips is loaded by hand and cost ~5 GB of scans to rebuild (decision D24).
_static_dbt = build_dbt_asset_selection([citibike_dbt_assets], dbt_select="tag:static")
daily_job = define_asset_job(
    "daily_job",
    selection=_ingest | AssetSelection.assets(weather_hourly_raw, citibike_dbt_assets) - _static_dbt)
# Full: everything, trip history included. Run by hand after loading trips; `auto` also
# picks it on the 2nd of each month.
full_job = define_asset_job(
    "full_job", selection=_ingest | AssetSelection.assets(weather_hourly_raw, citibike_dbt_assets))


def pick_job_name(now: datetime | None = None) -> str:
    now = now or datetime.now(timezone.utc)
    full_hour = int(os.environ.get("FULL_BUILD_HOUR_UTC", "6"))
    if os.environ.get("DBT_FULL_BUILD") == "1" or (now.hour == full_hour and now.day == 2):
        return "full_job"
    if now.hour == full_hour:
        return "daily_job"
    return "hourly_job"


defs = Definitions(
    assets=[gbfs_raw_files, weather_hourly_raw, citibike_dbt_assets],
    asset_checks=[files_loaded_recently, poll_coverage_last_hour, every_feed_fresh],
    jobs=[hourly_job, daily_job, full_job],
    resources={"dbt": DbtCliResource(project_dir=dbt_project, dbt_executable=_dbt_executable())},
)
