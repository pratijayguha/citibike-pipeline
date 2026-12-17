{#- Grain: one row per (source file, alert). Feed is usually empty. -#}
select
    alert_id,
    _snapshot_ts as polled_at,
    type as alert_type,
    station_ids as station_ids_json,
    summary,
    description,
    times as times_json,
    {{ epoch_to_timestamp('last_updated') }} as alert_updated_at,
    _source_file as source_file,
    _loaded_at as loaded_at
from {{ source('gbfs', 'system_alerts') }}
