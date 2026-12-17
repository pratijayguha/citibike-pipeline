{#- Grain: one row per station per New York service date.
    Answers "how many minutes a day does each station fail riders?"
    Percentages use in-service minutes as the denominator: a station that is
    closed (not installed or not renting) is not failing riders, it is closed. -#}
{{ config(tags=['daily'], **daily_incremental_config('service_date', ['station_id'])) }}

with hours as (
    select *
    from {{ ref('fct_station_availability_hour') }}
    {% if is_incremental() -%}
        where service_date >= date '{{ recent_local_dates()[0] }}'
    {%- endif %}
),

daily as (
    select
        station_id,
        service_date,
        sum(minutes_observed) as minutes_observed,
        sum(minutes_in_service) as minutes_in_service,
        sum(minutes_empty) as minutes_empty,
        sum(minutes_full) as minutes_full,
        sum(minutes_unavailable) as minutes_unavailable,
        sum(minutes_ebike_empty) as minutes_ebike_empty,
        sum(minutes_stale) as minutes_stale,
        sum(avg_bikes_available * minutes_observed) / nullif(sum(minutes_observed), 0) as avg_bikes_available,
        sum(avg_ebikes_available * minutes_observed) / nullif(sum(minutes_observed), 0) as avg_ebikes_available,
        min(min_bikes_available) as min_bikes_available,
        max(max_bikes_available) as max_bikes_available,
        max(max_reported_capacity) as max_reported_capacity
    from hours
    group by 1, 2
)

select
    station_id,
    service_date,
    minutes_observed,
    minutes_in_service,
    minutes_empty,
    minutes_full,
    minutes_ebike_empty,
    minutes_stale,
    minutes_unavailable,
    {{ dbt_utils.safe_divide('minutes_empty', 'minutes_in_service') }} as pct_time_empty,
    {{ dbt_utils.safe_divide('minutes_full', 'minutes_in_service') }} as pct_time_full,
    {{ dbt_utils.safe_divide('minutes_unavailable', 'minutes_in_service') }} as pct_time_unavailable,
    minutes_in_service > 0
    and minutes_unavailable < {{ var('sla_max_unavailable_share') }} * minutes_in_service as meets_availability_sla,
    -- Share of the local day the feed observed this station (DST days have 23 or 25 hours).
    minutes_observed / ({{ minutes_between(nyc_midnight_utc_expr('service_date'), nyc_midnight_utc_expr(dbt.dateadd('day', 1, 'service_date'))) }}) as observed_share_of_day,
    avg_bikes_available,
    avg_ebikes_available,
    {{ dbt_utils.safe_divide('avg_ebikes_available', 'avg_bikes_available') }} as ebike_share_of_available,
    min_bikes_available,
    max_bikes_available,
    max_reported_capacity
from daily
