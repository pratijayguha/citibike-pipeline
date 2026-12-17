{#-
  Grain: one row per station (short_name) per UTC hour (hour_start). hour_start_local is
  the same hour as NYC wall-clock DATETIME; it is not unique across the November DST
  fall-back, so the key uses the UTC hour.
  Built from fct_trips, valid-duration trips only (is_valid_duration). Departures count
  trips starting at the station in the hour, arrivals count trips ending there
  (bucketed by ended_at). Trips without a station do not appear on that side.
  net_flow = arrivals - departures. Hours with no activity have no row.
  Full table rebuild: grouped output is small (monthly partitions, clustered by station).
-#}
{{ config(
    partition_by=({'field': 'hour_start', 'data_type': 'timestamp', 'granularity': 'month'}
                  if target.type == 'bigquery' else none),
    cluster_by=(['station_short_name'] if target.type == 'bigquery' else none),
    tags=['static']
) }}

with valid_trips as (
    select
        started_at,
        ended_at,
        start_station_short_name,
        end_station_short_name,
        is_ebike,
        member_type
    from {{ ref('fct_trips') }}
    where is_valid_duration
),

departures as (
    select
        start_station_short_name as station_short_name,
        {{ trunc_ts('started_at', 'hour') }} as hour_start,
        count(*) as departures,
        countif(is_ebike) as ebike_departures,
        countif(member_type = 'member') as member_departures,
        countif(member_type = 'casual') as casual_departures
    from valid_trips
    where start_station_short_name is not null
    group by 1, 2
),

arrivals as (
    select
        end_station_short_name as station_short_name,
        {{ trunc_ts('ended_at', 'hour') }} as hour_start,
        count(*) as arrivals,
        countif(is_ebike) as ebike_arrivals
    from valid_trips
    where end_station_short_name is not null
    group by 1, 2
),

combined as (
    select
        coalesce(d.station_short_name, a.station_short_name) as station_short_name,
        coalesce(d.hour_start, a.hour_start) as hour_start,
        coalesce(d.departures, 0) as departures,
        coalesce(a.arrivals, 0) as arrivals,
        coalesce(d.ebike_departures, 0) as ebike_departures,
        coalesce(d.member_departures, 0) as member_departures,
        coalesce(d.casual_departures, 0) as casual_departures,
        coalesce(a.ebike_arrivals, 0) as ebike_arrivals
    from departures as d
    full outer join arrivals as a
        on
            d.station_short_name = a.station_short_name
            and d.hour_start = a.hour_start
)

select
    station_short_name,
    hour_start,
    {{ to_nyc_local('hour_start') }} as hour_start_local,
    departures,
    arrivals,
    arrivals - departures as net_flow,
    ebike_departures,
    member_departures,
    casual_departures,
    ebike_arrivals
from combined
