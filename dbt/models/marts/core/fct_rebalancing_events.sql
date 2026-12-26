{#- Inferred rebalancing visits. Grain: one row per inferred truck or valet visit
    to a station: a run of qualifying jumps in the same direction, each starting
    within var('rebalance_visit_gap_minutes') of the previous one ending (a truck
    unloading 6 + 6 + 6 bikes over three minutes is one visit, not three).

    A rider changes a station's bike count by one at a time. A jump of at least
    var('rebalance_min_bikes') bikes between consecutive reports no more than
    var('rebalance_max_gap_minutes') apart is far more likely a truck or a valet
    (drop_off when bikes rise, pick_up when they fall). Jumps while the station is
    not fully in service, or that coincide with a change in disabled bikes/docks of
    similar size, are excluded (maintenance and dock outages, not rebalancing).
    This is an inference with false positives (group rides) and false negatives
    (small top-ups); docs/modeling.md discusses it.

    Effect columns compare empty minutes in the hour before and after each event,
    from fct_station_availability_minute, which answers "did rebalancing work?". -#}
{{ config(tags=['daily'], **daily_incremental_config('event_date', ['station_id'])) }}

with reports as (
    select
        *,
        lag(last_reported_at) over w as prev_reported_at,
        lag(bikes_available) over w as prev_bikes_available,
        lag(bikes_disabled) over w as prev_bikes_disabled,
        lag(docks_disabled) over w as prev_docks_disabled,
        lag(is_fully_in_service) over w as prev_fully_in_service
    from {{ ref('int_station_status_changes') }}
    window w as (partition by station_id order by last_reported_at)
),

jumps as (
    select
        station_id,
        last_reported_at as event_at,
        prev_reported_at,
        prev_bikes_available as bikes_before,
        bikes_available as bikes_after,
        bikes_available - prev_bikes_available as bikes_delta,
        {{ minutes_between('prev_reported_at', 'last_reported_at') }} as gap_minutes
    from reports
    where
        prev_reported_at is not null
        and is_fully_in_service
        and prev_fully_in_service
        and abs(bikes_available - prev_bikes_available) >= {{ var('rebalance_min_bikes') }}
        and {{ minutes_between('prev_reported_at', 'last_reported_at') }} <= {{ var('rebalance_max_gap_minutes') }}
        -- a dock or bike outage moving bikes in or out of "disabled" is not a truck
        and abs((bikes_disabled - prev_bikes_disabled) + (docks_disabled - prev_docks_disabled))
        < {{ var('rebalance_min_bikes') }}
),

flagged as (
    select
        *,
        case when bikes_delta > 0 then 'drop_off' else 'pick_up' end as event_type,
        case
            when lag(event_at) over v is null then 1
            when
                lag(case when bikes_delta > 0 then 1 else -1 end) over v
                != case when bikes_delta > 0 then 1 else -1 end then 1
            when
                {{ minutes_between('lag(event_at) over v', 'prev_reported_at') }}
                > {{ var('rebalance_visit_gap_minutes') }} then 1
            else 0
        end as is_new_visit
    from jumps
    window v as (partition by station_id order by event_at)
),

numbered as (
    select
        *,
        sum(is_new_visit) over (
            partition by station_id order by event_at rows between unbounded preceding and current row
        ) as visit_number
    from flagged
),

visits as (
    select
        station_id,
        visit_number,
        any_value(event_type) as event_type,
        min(event_at) as event_at,
        max(event_at) as visit_end_at,
        min(prev_reported_at) as visit_start_report_at,
        array_agg(bikes_before order by event_at limit 1)[offset(0)] as bikes_before,
        array_agg(bikes_after order by event_at desc limit 1)[offset(0)] as bikes_after,
        sum(bikes_delta) as bikes_delta,
        count(*) as jump_count
    from numbered
    group by 1, 2
),

effect as (
    select
        j.station_id,
        j.event_at,
        sum(case when m.minute_ts < j.event_at and m.is_empty then 1 else 0 end) as empty_minutes_hour_before,
        sum(case when m.minute_ts > j.visit_end_at and m.is_empty then 1 else 0 end) as empty_minutes_hour_after,
        sum(case when m.minute_ts < j.event_at and m.is_full then 1 else 0 end) as full_minutes_hour_before,
        sum(case when m.minute_ts > j.visit_end_at and m.is_full then 1 else 0 end) as full_minutes_hour_after,
        sum(case when m.minute_ts < j.event_at then 1 else 0 end) as observed_minutes_before,
        sum(case when m.minute_ts > j.visit_end_at then 1 else 0 end) as observed_minutes_after
    from visits as j
    inner join {{ ref('fct_station_availability_minute') }} as m
        on
            j.station_id = m.station_id
            and m.minute_ts >= {{ add_minutes('j.event_at', -60) }}
            and m.minute_ts <= {{ add_minutes('j.visit_end_at', 60) }}
    where {{ recent_local_days_filter(add_minutes('m.minute_ts', 60)) }}
    group by 1, 2
)

select
    {{ dbt_utils.generate_surrogate_key(['j.station_id', 'j.event_at']) }} as rebalancing_event_id,
    j.station_id,
    j.event_at,
    {{ to_nyc_local('j.event_at') }} as event_at_local,
    {{ nyc_date('j.event_at') }} as event_date,
    j.event_type,
    j.bikes_before,
    j.bikes_after,
    j.bikes_delta,
    abs(j.bikes_delta) as bikes_moved,
    j.jump_count,
    {{ minutes_between('j.visit_start_report_at', 'j.visit_end_at') }} as visit_minutes,
    e.empty_minutes_hour_before,
    e.empty_minutes_hour_after,
    e.full_minutes_hour_before,
    e.full_minutes_hour_after,
    e.observed_minutes_before,
    e.observed_minutes_after
from visits as j
left join effect as e
    on j.station_id = e.station_id and j.event_at = e.event_at
-- insert only the days this run replaces; visits are built from the full history
where {{ recent_local_days_filter('j.event_at') }}
