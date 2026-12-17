{#- Grain: one row per current station. Where should trucks go?

    Combines three signals:
    1. Structural imbalance from trip history: expected net flow (arrivals minus
       departures) in the weekday AM and PM rush. Stations that drain in the
       morning need bikes before 7am; stations that fill need docks cleared.
    2. Observed failure from live GBFS: share of in-service time empty or full.
    3. Price of failure: estimated lost departures plus blocked arrivals per week
       (mart_demand_availability_gap), which ranks stations by riders affected.
    Plus what trucks already do there: inferred rebalancing events per day and
    whether empty time fell in the hour after a drop-off. -#}
{{ config(tags=['daily']) }}

with gap as (
    select
        station_id,
        sum(est_lost_departures) as est_lost_departures_per_week,
        sum(est_blocked_arrivals) as est_blocked_arrivals_per_week,
        sum(minutes_in_service) as minutes_in_service,
        sum(minutes_empty) as minutes_empty,
        sum(minutes_full) as minutes_full,
        sum(case when is_rush_hour then minutes_empty else 0 end) as rush_minutes_empty,
        sum(case when is_rush_hour then minutes_full else 0 end) as rush_minutes_full,
        sum(case when is_rush_hour then minutes_in_service else 0 end) as rush_minutes_in_service
    from {{ ref('mart_demand_availability_gap') }}
    group by 1
),

flow as (
    select
        station_short_name,
        sum(case
            when
                day_of_week <= 5 and hour_of_day >= {{ var('am_rush')[0] }}
                and hour_of_day < {{ var('am_rush')[1] }} then expected_net_flow
            else 0
        end) / 5 as weekday_am_net_flow,
        sum(case
            when
                day_of_week <= 5 and hour_of_day >= {{ var('pm_rush')[0] }}
                and hour_of_day < {{ var('pm_rush')[1] }} then expected_net_flow
            else 0
        end) / 5 as weekday_pm_net_flow,
        sum(expected_departures) / 7 as expected_daily_departures,
        sum(expected_arrivals) / 7 as expected_daily_arrivals
    from {{ ref('int_station_demand_baseline') }}
    group by 1
),

days as (
    select
        station_id,
        count(distinct service_date) as days_observed
    from {{ ref('fct_station_availability_hour') }}
    group by 1
),

trucks as (
    select
        station_id,
        sum(case when event_type = 'drop_off' then 1 else 0 end) as drop_offs,
        sum(case when event_type = 'pick_up' then 1 else 0 end) as pick_ups,
        sum(case when event_type = 'drop_off' then empty_minutes_hour_before end) as empty_minutes_before_drop_offs,
        sum(case when event_type = 'drop_off' then empty_minutes_hour_after end) as empty_minutes_after_drop_offs
    from {{ ref('fct_rebalancing_events') }}
    group by 1
),

joined as (
    select
        s.station_id,
        s.short_name,
        s.station_name,
        s.borough,
        s.latitude,
        s.longitude,
        s.capacity,
        coalesce(d.days_observed, 0) as days_observed,
        {{ dbt_utils.safe_divide('g.minutes_empty', 'g.minutes_in_service') }} as pct_time_empty,
        {{ dbt_utils.safe_divide('g.minutes_full', 'g.minutes_in_service') }} as pct_time_full,
        {{ dbt_utils.safe_divide('g.rush_minutes_empty', 'g.rush_minutes_in_service') }} as rush_pct_time_empty,
        {{ dbt_utils.safe_divide('g.rush_minutes_full', 'g.rush_minutes_in_service') }} as rush_pct_time_full,
        f.weekday_am_net_flow,
        f.weekday_pm_net_flow,
        f.expected_daily_departures,
        f.expected_daily_arrivals,
        coalesce(g.est_lost_departures_per_week, 0) as est_lost_departures_per_week,
        coalesce(g.est_blocked_arrivals_per_week, 0) as est_blocked_arrivals_per_week,
        coalesce(t.drop_offs, 0) as rebalancing_drop_offs,
        coalesce(t.pick_ups, 0) as rebalancing_pick_ups,
        {{ dbt_utils.safe_divide('coalesce(t.drop_offs, 0) + coalesce(t.pick_ups, 0)', 'd.days_observed') }}
            as rebalancing_events_per_day,
        t.empty_minutes_before_drop_offs,
        t.empty_minutes_after_drop_offs
    from {{ ref('dim_station_current') }} as s
    left join gap as g on s.station_id = g.station_id
    left join flow as f on s.short_name = f.station_short_name
    left join days as d on s.station_id = d.station_id
    left join trucks as t on s.station_id = t.station_id
)

select
    *,
    est_lost_departures_per_week + est_blocked_arrivals_per_week as riders_affected_per_week,
    case
        when est_lost_departures_per_week + est_blocked_arrivals_per_week < 1 then 'no action'
        when est_lost_departures_per_week >= est_blocked_arrivals_per_week then 'add bikes'
        else 'clear docks'
    end as recommended_action,
    case
        when weekday_am_net_flow <= -1 then 'stock before am rush'
        when weekday_am_net_flow >= 1 then 'clear before am rush'
        when weekday_pm_net_flow <= -1 then 'stock before pm rush'
        when weekday_pm_net_flow >= 1 then 'clear before pm rush'
        else 'balanced'
    end as rush_pattern,
    rank() over (order by est_lost_departures_per_week + est_blocked_arrivals_per_week desc) as need_rank
from joined
