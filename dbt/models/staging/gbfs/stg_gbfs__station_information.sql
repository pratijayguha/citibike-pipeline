{#- Grain: one row per (source file, station) = one station per hourly poll. -#}
with source as (
    select *
    from {{ source('gbfs', 'station_information') }}
    where station_id is not null
),

deduped as (
    select *
    from source
    qualify row_number() over (partition by _source_file, station_id order by _loaded_at) = 1
)

select
    station_id,
    _snapshot_ts as polled_at,
    trim(name) as station_name,
    -- short_name is the id used in the monthly trip files (e.g. '6140.05').
    trim(short_name) as short_name,
    lat as latitude,
    lon as longitude,
    region_id,
    capacity,
    coalesce(is_charging, false) as has_charging,
    _source_file as source_file,
    _loaded_at as loaded_at
from deduped
