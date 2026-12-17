{#- Grain: one row per calendar entry per poll.
    BigQuery only (json_query_array / json_value on the raw `payload` JSON text); there is no DuckDB twin for this feed.
    Deduplicated on _source_file (a file loaded twice keeps the latest load); the raw table is tiny so a window function is fine. -#}
with raw as (
    select *
    from {{ source('gbfs', 'system_calendar') }}
    where _snapshot_ts is not null
    {{ ci_source_filter('_snapshot_ts') }}
    qualify row_number() over (partition by _source_file order by _loaded_at desc) = 1
),

calendars as (
    select
        _snapshot_ts,
        _source_file,
        _loaded_at,
        cal
    from raw
    cross join unnest(json_query_array(payload, '$.calendars')) as cal
)

select
    _snapshot_ts as polled_at,
    safe_cast(json_value(cal, '$.start_month') as int64) as start_month,
    safe_cast(json_value(cal, '$.start_day') as int64) as start_day,
    safe_cast(json_value(cal, '$.end_month') as int64) as end_month,
    safe_cast(json_value(cal, '$.end_day') as int64) as end_day,
    safe_cast(json_value(cal, '$.start_year') as int64) as start_year,
    safe_cast(json_value(cal, '$.end_year') as int64) as end_year,
    _source_file as source_file,
    _loaded_at as loaded_at
from calendars
