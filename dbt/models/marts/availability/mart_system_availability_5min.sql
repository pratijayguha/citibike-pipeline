{#- Grain: one row per 5-minute slot (UTC slot_start) for the whole system.
    Counts are averages over the minutes of the slot, so "stations_empty = 120"
    means on average 120 stations were empty during those five minutes. This is
    the 5-minute reporting grid from decision D11; minute grain stays in the fact. -#}
{#- Also rebuilt hourly (D33); the hourly job passes mart_window_days 0, so only today's partition. -#}
{{ config(tags=['daily', 'hourly'], **daily_incremental_config('service_date')) }}

with minutes as (
    select *
    from {{ ref('fct_station_availability_minute') }}
    where {{ recent_local_days_filter('minute_ts') }}
),

per_minute as (
    select
        minute_ts,
        count(*) as stations_observed,
        sum(case when is_in_service then 1 else 0 end) as stations_in_service,
        sum(case when is_empty then 1 else 0 end) as stations_empty,
        sum(case when is_full then 1 else 0 end) as stations_full,
        sum(case when is_ebike_empty then 1 else 0 end) as stations_ebike_empty,
        sum(bikes_available) as bikes_available,
        sum(ebikes_available) as ebikes_available,
        sum(docks_available) as docks_available
    from minutes
    group by 1
)

select
    {{ floor_minutes('minute_ts', 5) }} as slot_start,
    {{ to_nyc_local(floor_minutes('minute_ts', 5)) }} as slot_start_local,
    {{ nyc_date(floor_minutes('minute_ts', 5)) }} as service_date,
    count(*) as minutes_observed,
    avg(stations_observed) as stations_observed,
    avg(stations_in_service) as stations_in_service,
    avg(stations_empty) as stations_empty,
    avg(stations_full) as stations_full,
    avg(stations_ebike_empty) as stations_ebike_empty,
    {{ dbt_utils.safe_divide('sum(stations_empty)', 'sum(stations_in_service)') }} as pct_stations_empty,
    {{ dbt_utils.safe_divide('sum(stations_full)', 'sum(stations_in_service)') }} as pct_stations_full,
    avg(bikes_available) as bikes_available,
    avg(ebikes_available) as ebikes_available,
    avg(docks_available) as docks_available
from per_minute
group by 1, 2, 3
