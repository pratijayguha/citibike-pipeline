import os
import sys
from datetime import datetime, timedelta, timezone
from typing import Any, Mapping

from dagster import (AssetCheckResult, AssetCheckSeverity, AssetExecutionContext, AssetKey,
                     MaterializeResult, asset, asset_check)
from dagster_dbt import DagsterDbtTranslator, DagsterDbtTranslatorSettings, DbtCliResource, dbt_assets

from .project import INGEST_DIR, dbt_project, ensure_manifest

PROJECT = os.environ.get("GCP_PROJECT", "citibike-pipeline-517921")
RAW_DATASET = os.environ.get("RAW_DATASET", "raw")
RAW_KEY = AssetKey("gbfs_raw_files")


@asset(key=RAW_KEY, group_name="ingest", compute_kind="python",
       description="GCS raw GBFS files loaded into BigQuery raw.* (ingest/load_gcs_to_bq.py).")
def gbfs_raw_files(context: AssetExecutionContext) -> MaterializeResult:
    if str(INGEST_DIR) not in sys.path:  # same relative layout locally and in the image
        sys.path.insert(0, str(INGEST_DIR))
    import load_gcs_to_bq

    summary = load_gcs_to_bq.run()
    meta: dict[str, Any] = {}
    for feed, s in summary.items():
        meta[f"{feed}_files"] = s["files"]
        meta[f"{feed}_rows"] = s["rows"]
        meta[f"{feed}_bad_files"] = s["bad_files"]
    context.log.info("loaded: %s", summary)
    return MaterializeResult(metadata=meta)


WEATHER_KEY = AssetKey("weather_hourly_raw")


@asset(key=WEATHER_KEY, group_name="ingest", compute_kind="python",
       description="Recent hourly NYC weather from Open-Meteo appended to BigQuery raw.weather_hourly "
                   "(ingest/refresh_weather_bq.py). Runs in the daily job only.")
def weather_hourly_raw(context: AssetExecutionContext) -> MaterializeResult:
    if str(INGEST_DIR) not in sys.path:
        sys.path.insert(0, str(INGEST_DIR))
    import refresh_weather_bq

    summary = refresh_weather_bq.run()
    context.log.info("weather: %s", summary)
    return MaterializeResult(metadata=summary)


def _query_one(sql: str) -> Any:
    from google.cloud import bigquery
    bq = bigquery.Client(project=PROJECT, location="us-east1")
    return list(bq.query(sql).result())[0]


@asset_check(asset=RAW_KEY, name="files_loaded_recently",
             description="At least one station_status file was loaded in the last 2 hours.")
def files_loaded_recently() -> AssetCheckResult:
    row = _query_one(f"""
        SELECT COUNT(*) AS n, MAX(loaded_at) AS last_loaded
        FROM `{PROJECT}.{RAW_DATASET}._loaded_files`
        WHERE file_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY)
          AND feed_type = 'station_status'
          AND loaded_at > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 2 HOUR)""")
    return AssetCheckResult(
        passed=row.n > 0, severity=AssetCheckSeverity.ERROR,
        metadata={"files_last_2h": row.n, "last_loaded_at": str(row.last_loaded)})


@asset_check(asset=RAW_KEY, name="poll_coverage_last_hour",
             description="Distinct minutes with a station_status file in the previous full UTC hour (warn below 55 of 60).")
def poll_coverage_last_hour() -> AssetCheckResult:
    end = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    start = end - timedelta(hours=1)
    row = _query_one(f"""
        WITH t AS (
          SELECT PARSE_TIMESTAMP('%Y%m%dT%H%M%SZ',
                   REGEXP_EXTRACT(file_name, r'_(\\d{{8}}T\\d{{6}}Z)\\.json\\.gz$')) AS ts
          FROM `{PROJECT}.{RAW_DATASET}._loaded_files`
          WHERE file_date BETWEEN DATE('{start:%Y-%m-%d}') AND DATE('{end:%Y-%m-%d}')
            AND feed_type = 'station_status')
        SELECT COUNT(DISTINCT TIMESTAMP_TRUNC(ts, MINUTE)) AS minutes
        FROM t WHERE ts >= TIMESTAMP('{start:%Y-%m-%d %H:%M:%S}') AND ts < TIMESTAMP('{end:%Y-%m-%d %H:%M:%S}')""")
    return AssetCheckResult(
        passed=row.minutes >= 55, severity=AssetCheckSeverity.WARN,
        metadata={"minutes_with_file": row.minutes, "hour_start_utc": str(start)})


# Expected polling interval per feed in minutes (poller/poller.py FEEDS, decision D31).
FEED_INTERVAL_MIN = {
    "station_status": 1, "ebikes_at_stations": 5,
    "station_information": 60, "system_alerts": 60, "system_information": 60, "system_hours": 60,
    "system_calendar": 60, "system_regions": 60, "system_pricing_plans": 60, "vehicle_types": 60,
}


@asset_check(asset=RAW_KEY, name="every_feed_fresh",
             description="Every polled feed has a file newer than 3x its interval plus 75 minutes "
                         "(the transform loads hourly). Uses the load ledger only, so it costs ~nothing.")
def every_feed_fresh() -> AssetCheckResult:
    from google.cloud import bigquery
    bq = bigquery.Client(project=PROJECT, location="us-east1")
    rows = bq.query(f"""
        SELECT feed_type,
               MAX(PARSE_TIMESTAMP('%Y%m%dT%H%M%SZ',
                   REGEXP_EXTRACT(file_name, r'_(\\d{{8}}T\\d{{6}}Z)\\.json\\.gz$'))) AS last_poll
        FROM `{PROJECT}.{RAW_DATASET}._loaded_files`
        WHERE file_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 2 DAY)
        GROUP BY 1""").result()
    last = {r.feed_type: r.last_poll for r in rows}
    now = datetime.now(timezone.utc)
    stale = {}
    for feed, every in FEED_INTERVAL_MIN.items():
        limit = timedelta(minutes=3 * every + 75)
        if feed not in last or now - last[feed] > limit:
            stale[feed] = str(last.get(feed))
    return AssetCheckResult(
        passed=not stale, severity=AssetCheckSeverity.WARN,
        metadata={"stale_feeds": stale or "none", **{f"last_{k}": str(v) for k, v in last.items()}})


class CitibikeTranslator(DagsterDbtTranslator):
    """dbt sources in `gbfs` (raw tables + ledger) are all produced by the load asset, so they map
    to its key and lineage reads load -> staging."""

    def __init__(self):
        super().__init__(settings=DagsterDbtTranslatorSettings(enable_duplicate_source_asset_keys=True))

    def get_asset_key(self, dbt_resource_props: Mapping[str, Any]) -> AssetKey:
        if dbt_resource_props["resource_type"] == "source" and dbt_resource_props["source_name"] == "gbfs":
            return RAW_KEY
        if dbt_resource_props["resource_type"] == "source" and dbt_resource_props["source_name"] == "weather":
            return WEATHER_KEY
        return super().get_asset_key(dbt_resource_props)


ensure_manifest()


def dbt_build_args(job_name: str) -> list[str]:
    # daily_incremental_config() puts dates in config(), which dbt caches when it parses.
    # The image's cached parse holds the build day's dates, so every run must parse afresh:
    # otherwise insert_overwrite deletes old partitions and inserts recent rows twice (D35).
    args = ["build", "--no-partial-parse"]
    if job_name == "hourly_job":
        # The hourly job also rebuilds the live marts; rewrite only today's partition (D33).
        args += ["--vars", '{"mart_window_days": 0}']
    return args


@dbt_assets(manifest=dbt_project.manifest_path, project=dbt_project,
            dagster_dbt_translator=CitibikeTranslator())
def citibike_dbt_assets(context: AssetExecutionContext, dbt: DbtCliResource):
    # Tests run inside `dbt build` and surface as asset checks. dagster-dbt adds --select
    # for the subset of assets the job selected (hourly vs daily, decision D15).
    yield from dbt.cli(dbt_build_args(context.run.job_name), context=context).stream()
