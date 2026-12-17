{#- Grain: one row per station per hour of week (day_of_week 1=Mon..7=Sun, local hour).
    Joins observed availability (live GBFS, since 2026-12-16) to expected demand
    (same-season trip history) to estimate demand lost to empty and full docks.

    est_lost_departures = expected departures in that hour x share of the hour the
    station was empty. It assumes demand is spread evenly within the hour and that a
    rider who finds an empty dock does not ride from this station. Riders who walk to
    a neighbour make it an upper bound on lost trips for the system, while riders who
    never open the app make it a lower bound for the station. docs/modeling.md has more. -#}
{{ config(tags=['daily']) }}

with live as (
    select
        station_id,
        {{ day_of_week_iso('cast(hour_start_local as date)') }} as day_of_week,
        extract(hour from hour_start_local) as hour_of_day,
        count(*) as observed_hours,
        sum(minutes_observed) as minutes_observed,
        sum(minutes_in_service) as minutes_in_service,
        sum(minutes_empty) as minutes_empty,
        sum(minutes_full) as minutes_full
    from {{ ref('fct_station_availability_hour') }}
    group by 1, 2, 3
),

stations as (
    select
        station_id,
        short_name,
        station_name,
        borough
    from {{ ref('dim_station_current') }}
)

select
    l.station_id,
    s.short_name,
    s.station_name,
    s.borough,
    l.day_of_week,
    l.hour_of_day,
    l.day_of_week >= 6 as is_weekend,
    l.day_of_week <= 5
    and (
        (l.hour_of_day >= {{ var('am_rush')[0] }} and l.hour_of_day < {{ var('am_rush')[1] }})
        or (l.hour_of_day >= {{ var('pm_rush')[0] }} and l.hour_of_day < {{ var('pm_rush')[1] }})
    ) as is_rush_hour,
    l.observed_hours,
    l.observed_hours < {{ var('min_observed_hours') }} as is_low_sample,
    l.minutes_observed,
    l.minutes_in_service,
    l.minutes_empty,
    l.minutes_full,
    {{ dbt_utils.safe_divide('l.minutes_empty', 'l.minutes_in_service') }} as pct_time_empty,
    {{ dbt_utils.safe_divide('l.minutes_full', 'l.minutes_in_service') }} as pct_time_full,
    coalesce(b.expected_departures, 0) as expected_departures,
    coalesce(b.expected_arrivals, 0) as expected_arrivals,
    b.station_short_name is not null as has_trip_history,
    coalesce(b.expected_departures, 0)
    * coalesce({{ dbt_utils.safe_divide('l.minutes_empty', 'l.minutes_in_service') }}, 0) as est_lost_departures,
    coalesce(b.expected_arrivals, 0)
    * coalesce({{ dbt_utils.safe_divide('l.minutes_full', 'l.minutes_in_service') }}, 0) as est_blocked_arrivals
from live as l
left join stations as s
    on l.station_id = s.station_id
left join {{ ref('int_station_demand_baseline') }} as b
    on
        s.short_name = b.station_short_name
        and l.day_of_week = b.day_of_week
        and l.hour_of_day = b.hour_of_day
