{#- Expected trip demand per station by hour of week, from trip history.
    Grain: one row per (station_short_name, day_of_week, hour_of_day), local time.

    Live availability starts 2026-12-16 and trip history ends 2026-11-30, so the
    two never overlap in time. Demand for the live period is therefore estimated
    from the same season in history: the months in var('demand_baseline_months')
    (winter by default). expected_* = average trips in one occurrence of that
    hour of week = total trips / number of such weekdays in the baseline months. -#}
{{ config(materialized='table', tags=['static']) }}

with trips as (
    select
        station_short_name,
        hour_start_local,
        cast(hour_start_local as date) as local_date,
        departures,
        arrivals
    from {{ ref('fct_station_hour_trips') }}
    where extract(month from hour_start_local) in ({{ var('demand_baseline_months') | join(', ') }})
),

bounds as (
    select
        min(local_date) as first_date,
        max(local_date) as last_date
    from trips
),

days_per_weekday as (
    select
        d.day_of_week,
        count(*) as baseline_days
    from {{ ref('dim_date') }} as d
    cross join bounds as b
    where
        d.date_day between b.first_date and b.last_date
        and d.month in ({{ var('demand_baseline_months') | join(', ') }})
    group by 1
),

totals as (
    select
        station_short_name,
        {{ day_of_week_iso('local_date') }} as day_of_week,
        extract(hour from hour_start_local) as hour_of_day,
        sum(departures) as departures,
        sum(arrivals) as arrivals
    from trips
    group by 1, 2, 3
)

select
    t.station_short_name,
    t.day_of_week,
    t.hour_of_day,
    d.baseline_days,
    t.departures as baseline_departures,
    t.arrivals as baseline_arrivals,
    t.departures / d.baseline_days as expected_departures,
    t.arrivals / d.baseline_days as expected_arrivals,
    (t.arrivals - t.departures) / d.baseline_days as expected_net_flow
from totals as t
inner join days_per_weekday as d
    on t.day_of_week = d.day_of_week
