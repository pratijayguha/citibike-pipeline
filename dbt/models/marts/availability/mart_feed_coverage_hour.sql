{#- Pipeline observability. Grain: one row per UTC hour since the first poll.
    How many of the hour's 60 minutes had at least one station_status poll, and from
    which feed: the Railway poller polls at second :30, the PC backup collector at
    :05 (decision D10). Built from the load ledger, so it is tiny and cheap. -#}
{{ config(tags=['daily']) }}

with polls as (
    select
        {{ ts_from_gbfs_file('file_name') }} as polled_at,
        row_count
    from {{ source('gbfs', '_loaded_files') }}
    where feed_type = 'station_status'
),

classified as (
    select
        polled_at,
        {{ trunc_ts('polled_at', 'minute') }} as polled_minute,
        {{ trunc_ts('polled_at', 'hour') }} as hour_start,
        case
            when extract(second from polled_at) between 25 and 40 then 'railway'
            when extract(second from polled_at) < 25 then 'pc_backup'
            else 'other'
        end as feed_source,
        row_count
    from polls
),

hours as (
    {{ hour_spine_since(var('live_start_date')) }}
)

select
    h.date_hour as hour_start,
    {{ to_nyc_local('h.date_hour') }} as hour_start_local,
    count(distinct c.polled_minute) as minutes_polled,
    60 - count(distinct c.polled_minute) as minutes_missing,
    count(distinct case when c.feed_source = 'railway' then c.polled_minute end) as minutes_polled_railway,
    count(distinct case when c.feed_source = 'pc_backup' then c.polled_minute end) as minutes_polled_pc_backup,
    count(c.polled_at) as files_loaded,
    avg(c.row_count) as avg_stations_per_poll
from hours as h
left join classified as c
    on h.date_hour = c.hour_start
-- Start at the first poll: hours before the collector existed are not gaps.
where h.date_hour >= (select min(c0.hour_start) from classified as c0)
group by 1, 2
