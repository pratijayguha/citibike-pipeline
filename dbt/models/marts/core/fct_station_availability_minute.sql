{#-
  Periodic snapshot fact. Grain: one row per station per UTC minute in which the
  station appeared in at least one poll. Minutes with no poll are absent; coverage
  is measured, not imputed (see mart_feed_coverage_hour).

  Incremental design (decisions D15, D17):
  - Watermark: max(loaded_at) in the table. New raw rows are those loaded after it,
    so late files from the backup feed are still picked up.
  - Insert-only. Two polls can land in the same minute (Railway at :30, PC backup at
    :05). Within one batch the latest poll in the minute wins; a minute already in the
    table is never replaced. At minute grain the two polls are equivalent observations.
  - Polls older than var('merge_window_days') are ignored by normal runs; rerun with
    --vars '{backfill_from: YYYY-MM-DD}' to insert older late data.
  - Watermarks are resolved to literals before the query runs so BigQuery prunes
    raw partitions and `_loaded_at` clusters.
-#}
{{ config(
    materialized='incremental',
    incremental_strategy=('merge' if target.type == 'bigquery' else 'append'),
    partition_by=({'field': 'minute_ts', 'data_type': 'timestamp', 'granularity': 'day'}
                  if target.type == 'bigquery' else none),
    cluster_by=(['station_id'] if target.type == 'bigquery' else none),
    on_schema_change='append_new_columns',
    tags=['hourly'],
) }}

{%- set window_start = ts_days_ago(var('merge_window_days')) -%}
{%- if var('backfill_from') -%}
  {%- set window_start = "timestamp '" ~ var('backfill_from') ~ " 00:00:00'" -%}
{%- endif -%}

{%- if is_incremental() -%}
  {%- set watermark = scalar_ts_literal(
        "select max(loaded_at) from " ~ this ~ " where minute_ts >= " ~ ts_days_ago(var('merge_window_days') + 2),
        "timestamp '1970-01-01 00:00:00'") -%}
    {%- if var('backfill_from') -%}{%- set watermark = "timestamp '1970-01-01 00:00:00'" -%}{%- endif -%}
{%- endif %}

with polls as (
    select *
    from {{ ref('stg_gbfs__station_status') }}
    {% if is_incremental() -%}
        where
            loaded_at > {{ watermark }}
            and polled_at >= {{ window_start }}
    {%- endif %}
),

one_per_minute as (
    select *
    from polls
    qualify row_number() over (
        partition by station_id, polled_minute
        order by polled_at desc, loaded_at asc, source_file asc
    ) = 1
),

{% if is_incremental() -%}
{%- set first_minute = scalar_ts_literal(
      "select min(" ~ trunc_ts('polled_at', 'minute') ~ ") from " ~ ref('stg_gbfs__station_status')
      ~ " where loaded_at > " ~ watermark ~ " and polled_at >= " ~ window_start,
      window_start) %}
    already_loaded as (
        select
            station_id,
            minute_ts
        from {{ this }}
        where minute_ts >= {{ first_minute }}
    ),
{%- endif %}

new_minutes as (
    select p.*
    from one_per_minute as p
    {% if is_incremental() -%}
        left join already_loaded as a
            on p.station_id = a.station_id and p.polled_minute = a.minute_ts
        where a.station_id is null
    {%- endif %}
)

select
    station_id,
    polled_minute as minute_ts,
    polled_at,
    last_reported_at,
    bikes_available,
    ebikes_available,
    classic_bikes_available,
    bikes_disabled,
    docks_available,
    docks_disabled,
    bikes_available + bikes_disabled + docks_available + docks_disabled as reported_capacity,
    is_installed,
    is_renting,
    is_returning,
    is_installed and is_renting as is_in_service,
    -- A rider arriving to take a bike finds none.
    (is_installed and is_renting and bikes_available = 0) as is_empty,
    -- A rider arriving to return a bike finds no free dock.
    (is_installed and is_returning and docks_available = 0) as is_full,
    -- No e-bike to rent while the station is in service.
    (is_installed and is_renting and coalesce(ebikes_available, 0) = 0) as is_ebike_empty,
    -- The station has not sent a report for an hour: its counts may be stale.
    coalesce({{ minutes_between('last_reported_at', 'polled_at') }} > 60, true) as is_stale,
    loaded_at
from new_minutes
