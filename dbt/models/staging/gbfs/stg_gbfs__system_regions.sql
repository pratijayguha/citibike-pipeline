{#- Grain: one row per region per poll.
    BigQuery only (json_query_array / json_value on the raw `payload` JSON text); there is no DuckDB twin for this feed.
    Deduplicated on _source_file (a file loaded twice keeps the latest load); the raw table is tiny so a window function is fine. -#}
with raw as (
    select *
    from {{ source('gbfs', 'system_regions') }}
    where _snapshot_ts is not null
    {{ ci_source_filter('_snapshot_ts') }}
    qualify row_number() over (partition by _source_file order by _loaded_at desc) = 1
),

regions as (
    select
        _snapshot_ts,
        _source_file,
        _loaded_at,
        region
    from raw
    cross join unnest(json_query_array(payload, '$.regions')) as region
)

select
    _snapshot_ts as polled_at,
    json_value(region, '$.region_id') as region_id,
    json_value(region, '$.name') as region_name,
    _source_file as source_file,
    _loaded_at as loaded_at
from regions
