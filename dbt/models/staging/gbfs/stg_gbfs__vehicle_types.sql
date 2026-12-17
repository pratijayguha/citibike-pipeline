{#- Grain: one row per vehicle type per poll.
    BigQuery only (json_query_array / json_value on the raw `payload` JSON text); there is no DuckDB twin for this feed.
    Deduplicated on _source_file (a file loaded twice keeps the latest load); the raw table is tiny so a window function is fine. -#}
with raw as (
    select *
    from {{ source('gbfs', 'vehicle_types') }}
    where _snapshot_ts is not null
    {{ ci_source_filter('_snapshot_ts') }}
    qualify row_number() over (partition by _source_file order by _loaded_at desc) = 1
),

types as (
    select
        _snapshot_ts,
        _source_file,
        _loaded_at,
        vt
    from raw
    cross join unnest(json_query_array(payload, '$.vehicle_types')) as vt
)

select
    _snapshot_ts as polled_at,
    json_value(vt, '$.vehicle_type_id') as vehicle_type_id,
    json_value(vt, '$.form_factor') as form_factor,
    json_value(vt, '$.propulsion_type') as propulsion_type,
    -- absent for human-powered vehicles
    safe_cast(json_value(vt, '$.max_range_meters') as float64) as max_range_meters,
    json_value(vt, '$.name') as name,
    _source_file as source_file,
    _loaded_at as loaded_at
from types
