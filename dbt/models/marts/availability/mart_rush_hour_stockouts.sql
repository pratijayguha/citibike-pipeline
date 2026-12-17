{#- Grain: one row per station per workday (New York date) per rush period (am / pm).
    Rush windows come from vars am_rush and pm_rush; workdays exclude weekends and
    US federal holidays (dim_date.is_workday). est_lost_departures prices each
    empty minute with the station's expected departures for that hour (same-season
    trip history, see int_station_demand_baseline). -#}
{{ config(tags=['daily']) }}

with hours as (
    select
        h.*,
        extract(hour from h.hour_start_local) as hour_of_day,
        case
            when
                extract(hour from h.hour_start_local) >= {{ var('am_rush')[0] }}
                and extract(hour from h.hour_start_local) < {{ var('am_rush')[1] }} then 'am'
            when
                extract(hour from h.hour_start_local) >= {{ var('pm_rush')[0] }}
                and extract(hour from h.hour_start_local) < {{ var('pm_rush')[1] }} then 'pm'
        end as rush_period
    from {{ ref('fct_station_availability_hour') }} as h
    inner join {{ ref('dim_date') }} as d
        on h.service_date = d.date_day
    where d.is_workday
),

priced as (
    select
        h.*,
        coalesce(b.expected_departures, 0) as expected_departures,
        coalesce(b.expected_arrivals, 0) as expected_arrivals
    from hours as h
    left join {{ ref('dim_station_current') }} as s
        on h.station_id = s.station_id
    left join {{ ref('int_station_demand_baseline') }} as b
        on
            s.short_name = b.station_short_name
            and {{ day_of_week_iso('h.service_date') }} = b.day_of_week
            and h.hour_of_day = b.hour_of_day
    where h.rush_period is not null
),

per_period as (
    select
        station_id,
        service_date,
        rush_period,
        count(*) as hours_observed,
        sum(minutes_observed) as minutes_observed,
        sum(minutes_in_service) as minutes_in_service,
        sum(minutes_empty) as minutes_empty,
        sum(minutes_full) as minutes_full,
        sum(expected_departures) as expected_departures,
        sum(expected_arrivals) as expected_arrivals,
        sum(expected_departures * coalesce({{ dbt_utils.safe_divide('minutes_empty', 'minutes_in_service') }}, 0))
            as est_lost_departures,
        sum(expected_arrivals * coalesce({{ dbt_utils.safe_divide('minutes_full', 'minutes_in_service') }}, 0))
            as est_blocked_arrivals
    from priced
    group by 1, 2, 3
)

select
    station_id,
    service_date,
    rush_period,
    hours_observed,
    minutes_observed,
    minutes_in_service,
    minutes_empty,
    minutes_full,
    {{ dbt_utils.safe_divide('minutes_empty', 'minutes_in_service') }} as pct_time_empty,
    {{ dbt_utils.safe_divide('minutes_full', 'minutes_in_service') }} as pct_time_full,
    minutes_empty > 0 or minutes_full > 0 as had_stockout,
    expected_departures,
    expected_arrivals,
    est_lost_departures,
    est_blocked_arrivals,
    rank() over (
        partition by service_date, rush_period
        order by est_lost_departures + est_blocked_arrivals desc, minutes_empty + minutes_full desc
    ) as stockout_rank
from per_period
