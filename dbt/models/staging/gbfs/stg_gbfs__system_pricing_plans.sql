{#- Grain: one row per pricing plan per poll.
    BigQuery only (json_query_array / json_value on the raw `payload` JSON text); there is no DuckDB twin for this feed.
    Deduplicated on _source_file (a file loaded twice keeps the latest load); the raw table is tiny so a window function is fine. -#}
with raw as (
    select *
    from {{ source('gbfs', 'system_pricing_plans') }}
    where _snapshot_ts is not null
    {{ ci_source_filter('_snapshot_ts') }}
    qualify row_number() over (partition by _source_file order by _loaded_at desc) = 1
),

plans as (
    select
        _snapshot_ts,
        _source_file,
        _loaded_at,
        plan
    from raw
    cross join unnest(json_query_array(payload, '$.plans')) as plan
)

select
    _snapshot_ts as polled_at,
    json_value(plan, '$.plan_id') as plan_id,
    json_value(plan, '$.name') as plan_name,
    json_value(plan, '$.currency') as currency,
    -- the feed sends price as a string ("4.99")
    safe_cast(json_value(plan, '$.price') as numeric) as price,
    safe_cast(json_value(plan, '$.is_taxable') as bool) as is_taxable,
    json_value(plan, '$.description') as description,
    json_query(plan, '$.per_min_pricing') as per_min_pricing_json,
    json_query(plan, '$.per_km_pricing') as per_km_pricing_json,
    _source_file as source_file,
    _loaded_at as loaded_at
from plans
