{#- Grain: one row per (station_id, last_reported) = one distinct station report.
    Both feeds (Railway poller and PC backup) and repeated polls of an unchanged
    report collapse here; this is the dedupe key from decision D10. The first poll
    that saw the report is kept. Window: the polls the calling model asks for, via
    the `since` argument, so BigQuery prunes raw partitions. -#}
{{ config(materialized='ephemeral') }}

select
    station_id,
    last_reported_at,
    min(polled_at) as first_polled_at,
    any_value(bikes_available) as bikes_available,
    any_value(ebikes_available) as ebikes_available,
    any_value(bikes_disabled) as bikes_disabled,
    any_value(docks_available) as docks_available,
    any_value(docks_disabled) as docks_disabled,
    logical_and(is_installed and is_renting and is_returning) as is_fully_in_service
from {{ ref('stg_gbfs__station_status') }}
where
    last_reported_at is not null
    and {{ recent_local_days_filter('polled_at') }}
group by 1, 2
