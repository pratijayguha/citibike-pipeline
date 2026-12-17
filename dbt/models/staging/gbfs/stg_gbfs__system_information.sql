{#- Grain: one row per poll (source file).
    BigQuery only (json_query_array / json_value on the raw `payload` JSON text); there is no DuckDB twin for this feed.
    Deduplicated on _source_file (a file loaded twice keeps the latest load); the raw table is tiny so a window function is fine.
    Only fields the feed actually sends are exposed (no phone_number / email today). -#}
with raw as (
    select *
    from {{ source('gbfs', 'system_information') }}
    where _snapshot_ts is not null
    {{ ci_source_filter('_snapshot_ts') }}
    qualify row_number() over (partition by _source_file order by _loaded_at desc) = 1
)

select
    _snapshot_ts as polled_at,
    json_value(payload, '$.system_id') as system_id,
    json_value(payload, '$.name') as system_name,
    json_value(payload, '$.operator') as operator,
    json_value(payload, '$.timezone') as timezone,
    json_value(payload, '$.language') as language,
    json_value(payload, '$.url') as url,
    json_value(payload, '$.purchase_url') as purchase_url,
    safe_cast(json_value(payload, '$.start_date') as date) as start_date,
    feed_version,
    _source_file as source_file,
    _loaded_at as loaded_at
from raw
