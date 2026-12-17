{#- Grain: one row per poll (source file).
    BigQuery only (json_query_array / json_value on the raw `payload` JSON text); there is no DuckDB twin for this feed.
    Deduplicated on _source_file (a file loaded twice keeps the latest load); the raw table is tiny so a window function is fine.
    Stations are deliberately not unnested: no row schema has been published yet (decision D28). -#}
with raw as (
    select *
    from {{ source('gbfs', 'ebikes_at_stations') }}
    where _snapshot_ts is not null
    {{ ci_source_filter('_snapshot_ts') }}
    qualify row_number() over (partition by _source_file order by _loaded_at desc) = 1
)

select
    _snapshot_ts as polled_at,
    feed_version,
    item_count as station_count,
    json_query(payload, '$.stations') as stations_json,
    _source_file as source_file,
    _loaded_at as loaded_at
from raw
