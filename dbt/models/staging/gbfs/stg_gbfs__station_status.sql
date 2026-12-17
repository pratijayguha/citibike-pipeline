{#- Grain: one row per station per poll (source file).
    Typed and renamed only. No window functions here on purpose: a QUALIFY in this
    view would stop BigQuery pushing the incremental `_loaded_at` / `_snapshot_ts`
    filters down to raw, and every hourly run would scan all of raw. A file loaded
    twice (rare, see ingest/load_gcs_to_bq.py) is deduplicated downstream, where
    every consumer already dedupes on (station_id, minute) or (station_id, last_reported). -#}
with deduped as (
    select *
    from {{ source('gbfs', 'station_status') }}
    where station_id is not null
    {{ ci_source_filter('_snapshot_ts') }}
)

select
    station_id,
    _snapshot_ts as polled_at,
    {{ trunc_ts('_snapshot_ts', 'minute') }} as polled_minute,
    -- GBFS sends 86400 (1970-01-02) for stations that have never reported; treat as unknown.
    case when last_reported > 946684800 then {{ epoch_to_timestamp('last_reported') }} end as last_reported_at,
    last_reported as last_reported_epoch,
    num_bikes_available as bikes_available,
    num_ebikes_available as ebikes_available,
    num_bikes_available - coalesce(num_ebikes_available, 0) as classic_bikes_available,
    num_bikes_disabled as bikes_disabled,
    num_docks_available as docks_available,
    num_docks_disabled as docks_disabled,
    is_installed = 1 as is_installed,
    is_renting = 1 as is_renting,
    is_returning = 1 as is_returning,
    {{ epoch_to_timestamp('feed_last_updated') }} as feed_updated_at,
    _source_file as source_file,
    _loaded_at as loaded_at
from deduped
