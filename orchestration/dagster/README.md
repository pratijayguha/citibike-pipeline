# Dagster code location

`citibike_dagster/definitions.py` exposes `defs`: asset `gbfs_raw_files` (load GCS -> BigQuery raw),
the dbt project as assets (sources `gbfs.*` link to `gbfs_raw_files`), two Python asset checks, and
jobs `hourly_job` (`+tag:hourly`) and `daily_job` (everything, decision D15).

Production is one-shot, no daemon or webserver (D8): the hourly Railway cron runs
`python orchestration/dagster/run_once.py` (`--job auto` picks `daily_job` at `FULL_BUILD_HOUR_UTC`,
default 6, or when `DBT_FULL_BUILD=1`). Locally:

    DBT_TARGET=dev DBT_DEV_DATASET=dbt_dev python orchestration/dagster/run_once.py --job hourly

Local UI (screenshots only; reparses dbt automatically if models changed):

    cd orchestration/dagster && DBT_TARGET=dev DBT_DEV_DATASET=dbt_dev dagster dev -m citibike_dagster.definitions
