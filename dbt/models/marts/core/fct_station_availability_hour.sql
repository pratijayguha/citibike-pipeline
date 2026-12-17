{#- Rollup of fct_station_availability_minute. Grain: one row per station per UTC hour
    (hour_start), with the New York wall-clock hour and service date alongside.
    Rebuilt for the last few local days each daily run (insert_overwrite by date). -#}
{{ config(tags=['daily'], **daily_incremental_config('service_date', ['station_id'])) }}

with minutes as (
    select *
    from {{ ref('fct_station_availability_minute') }}
    where {{ recent_local_days_filter('minute_ts') }}
)

select
    station_id,
    {{ trunc_ts('minute_ts', 'hour') }} as hour_start,
    {{ to_nyc_local(trunc_ts('minute_ts', 'hour')) }} as hour_start_local,
    {{ nyc_date('minute_ts') }} as service_date,
    count(*) as minutes_observed,
    sum(case when is_in_service then 1 else 0 end) as minutes_in_service,
    sum(case when is_empty then 1 else 0 end) as minutes_empty,
    sum(case when is_full then 1 else 0 end) as minutes_full,
    -- Counted once: a station with every bike and dock disabled is both empty and full.
    sum(case when is_in_service and (is_empty or is_full) then 1 else 0 end) as minutes_unavailable,
    sum(case when is_ebike_empty then 1 else 0 end) as minutes_ebike_empty,
    sum(case when is_stale then 1 else 0 end) as minutes_stale,
    avg(bikes_available) as avg_bikes_available,
    avg(ebikes_available) as avg_ebikes_available,
    avg(docks_available) as avg_docks_available,
    min(bikes_available) as min_bikes_available,
    max(bikes_available) as max_bikes_available,
    max(reported_capacity) as max_reported_capacity
from minutes
group by 1, 2, 3, 4
