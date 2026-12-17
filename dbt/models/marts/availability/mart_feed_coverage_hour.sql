{#- Pipeline observability. Grain: one row per UTC hour since the first poll.
    How many of the hour's 60 minutes had at least one station_status poll, and from
    which feed: the Railway poller polls at second :30, the PC backup collector at
    :05 (decision D10). Built from the load ledger, so it is tiny and cheap, and it is
    rebuilt by the hourly job (D33). BigQuery only (timestamp_add, timestamp_diff).

    - Railway coverage counts only from var('railway_live_at') (D32). Railway-style files
      before it were manual tests: they are labelled 'railway_test', still count towards
      minutes_polled (they are real observations) but not towards Railway coverage.
    - is_complete is false until a poll at or after the hour's end has been loaded, so the
      hour in progress (and any hour whose last minutes await the next load) is flagged
      partial; the dashboard shows complete hours only. -#}
{{ config(tags=['daily', 'hourly']) }}

{%- set railway_live = "cast('" ~ var('railway_live_at') ~ "' as timestamp)" %}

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
            when extract(second from polled_at) < 25 then 'pc_backup'
            when polled_at < {{ railway_live }} then 'railway_test'
            when extract(second from polled_at) between 25 and 40 then 'railway'
            else 'other'
        end as feed_source,
        row_count
    from polls
),

minutes as (
    select
        hour_start,
        polled_minute,
        max(case when feed_source = 'railway' then 1 else 0 end) as has_railway,
        max(case when feed_source = 'pc_backup' then 1 else 0 end) as has_pc_backup
    from classified
    group by 1, 2
),

minute_counts as (
    select
        hour_start,
        count(*) as minutes_polled,
        sum(has_railway) as minutes_polled_railway,
        sum(has_pc_backup) as minutes_polled_pc_backup,
        sum(case when has_railway = 0 and polled_minute >= {{ railway_live }} then 1 else 0 end)
            as minutes_railway_missed_backup_polled
    from minutes
    group by 1
),

file_counts as (
    select
        hour_start,
        count(*) as files_loaded,
        sum(case when feed_source = 'railway_test' then 1 else 0 end) as railway_test_files,
        avg(row_count) as avg_stations_per_poll
    from classified
    group by 1
),

hours as (
    {{ hour_spine_since(var('live_start_date')) }}
),

spine as (
    select
        date_hour as hour_start,
        -- Minutes of the hour at or after Railway go-live: 60, 0, or part of the go-live hour.
        case
            when timestamp_add(date_hour, interval 1 hour) <= {{ railway_live }} then 0
            when date_hour >= {{ railway_live }} then 60
            else 60 - timestamp_diff({{ railway_live }}, date_hour, minute)
        end as railway_expected_minutes,
        -- Complete once a poll at or after the hour's end is loaded: wall-clock time alone would
        -- call an hour complete before the next hourly load brings in its last minutes.
        timestamp_add(date_hour, interval 1 hour) <= (select max(c1.polled_at) from classified as c1) as is_complete
    from hours
    -- Start at the first poll: hours before the collector existed are not gaps.
    where date_hour >= (select min(c0.hour_start) from classified as c0)
)

select
    s.hour_start,
    {{ to_nyc_local('s.hour_start') }} as hour_start_local,
    s.is_complete,
    coalesce(m.minutes_polled, 0) as minutes_polled,
    60 - coalesce(m.minutes_polled, 0) as minutes_missing,
    coalesce(m.minutes_polled_railway, 0) as minutes_polled_railway,
    coalesce(m.minutes_polled_pc_backup, 0) as minutes_polled_pc_backup,
    s.railway_expected_minutes,
    s.railway_expected_minutes - coalesce(m.minutes_polled_railway, 0) as minutes_missing_railway,
    coalesce(m.minutes_railway_missed_backup_polled, 0) as minutes_railway_missed_backup_polled,
    coalesce(f.files_loaded, 0) as files_loaded,
    coalesce(f.railway_test_files, 0) as railway_test_files,
    f.avg_stations_per_poll
from spine as s
left join minute_counts as m
    on s.hour_start = m.hour_start
left join file_counts as f
    on s.hour_start = f.hour_start
