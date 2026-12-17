{#-
  Grain: one row per ride_id (deduplicated, latest loaded_at wins).

  Incremental design:
  - Watermark: max(loaded_at) in this table, resolved to a literal (scalar_ts_literal)
    so BigQuery can prune on constants. New rows are those loaded after it.
  - Merge on ride_id. Trips only change when a monthly file lands, so the new batch
    is small relative to the table. The destination scan is limited with
    incremental_predicates to started_at >= the earliest started_at in the new batch
    (also a literal), so older monthly partitions are not scanned.
  - Partitioned by month of started_at (few partitions), clustered by station.

  is_valid_duration: duration between 60 seconds and 24 hours inclusive. Shorter trips
  are mostly dock fumbles/re-docks, longer ones are lost or unreturned bikes.
  Trips with a missing station are kept and flagged (has_start_station / has_end_station).
-#}
{%- set new_rows_filter -%}
    {%- if is_incremental() -%}
        {%- set watermark = scalar_ts_literal(
              "select max(loaded_at) from " ~ this,
              "timestamp '1970-01-01 00:00:00'") -%}
        where loaded_at > {{ watermark }}
    {%- endif -%}
{%- endset -%}

{%- set predicates = none -%}
{%- if is_incremental() -%}
    {%- set first_start = scalar_ts_literal(
          "select min(started_at) from " ~ ref('stg_citibike__trips') ~ " " ~ new_rows_filter,
          "timestamp '1970-01-01 00:00:00'") -%}
    {%- set predicates = ["DBT_INTERNAL_DEST.started_at >= " ~ first_start] -%}
{%- endif -%}

{{ config(
    materialized='incremental',
    incremental_strategy=('merge' if target.type == 'bigquery' else 'delete+insert'),
    unique_key='ride_id',
    incremental_predicates=(predicates if target.type == 'bigquery' else none),
    partition_by=({'field': 'started_at', 'data_type': 'timestamp', 'granularity': 'month'}
                  if target.type == 'bigquery' else none),
    cluster_by=(['start_station_short_name', 'end_station_short_name'] if target.type == 'bigquery' else none),
    on_schema_change='append_new_columns',
    tags=['static']
) }}

with trips as (
    select *
    from {{ ref('stg_citibike__trips') }}
    {{ new_rows_filter }}
),

deduped as (
    select *
    from trips
    qualify row_number() over (partition by ride_id order by loaded_at desc) = 1
)

select
    ride_id,
    started_at,
    ended_at,
    started_at_local,
    ended_at_local,
    date(started_at_local) as start_date_local,
    extract(hour from started_at_local) as start_hour_local,
    start_station_short_name,
    end_station_short_name,
    rideable_type,
    is_ebike,
    member_type,
    duration_seconds,
    round(duration_seconds / 60.0, 2) as duration_minutes,
    is_round_trip,
    duration_seconds between 60 and 86400 as is_valid_duration,
    has_start_station,
    has_end_station,
    loaded_at
from deduped
