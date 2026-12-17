{#- Grain: one row per rental_hours entry per poll.
    BigQuery only (json_query_array / json_value on the raw `payload` JSON text); there is no DuckDB twin for this feed.
    Deduplicated on _source_file (a file loaded twice keeps the latest load); the raw table is tiny so a window function is fine.
    The feed is currently an empty list (24/7 service), so this model is empty until Citi Bike publishes hours. -#}
with raw as (
    select *
    from {{ source('gbfs', 'system_hours') }}
    where _snapshot_ts is not null
    {{ ci_source_filter('_snapshot_ts') }}
    qualify row_number() over (partition by _source_file order by _loaded_at desc) = 1
),

hours as (
    select
        _snapshot_ts,
        _source_file,
        _loaded_at,
        entry
    from raw
    cross join unnest(json_query_array(payload, '$.rental_hours')) as entry
)

select
    _snapshot_ts as polled_at,
    json_query(entry, '$.user_types') as user_types_json,
    json_query(entry, '$.days') as days_json,
    json_value(entry, '$.start_time') as start_time,
    json_value(entry, '$.end_time') as end_time,
    _source_file as source_file,
    _loaded_at as loaded_at
from hours
