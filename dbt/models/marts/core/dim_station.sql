{#-
  Grain: one row per station version (SCD type 2): (station_id, valid_from) is unique.
  Built from snap_gbfs__stations. valid_to is 9999-12-31 23:59:59 for the current version, so
  point-in-time joins can use `ts >= valid_from and ts < valid_to`. Stations that left the feed
  have no current row (their last version is closed). version_number is 1 for the earliest
  version captured by the snapshot.
  borough comes from a point-in-polygon test against the five NYC county boundaries
  (US Census, simplified to 30 m, seed nyc_boroughs). A station within 30 m of a
  boundary can be misassigned; points outside all five are 'Outside NYC'.
-#}
{{ config(materialized='table') }}

with snapshot as (
    select *
    from {{ ref('snap_gbfs__stations') }}
),

boroughs as (
    select
        borough,
        {{ geography_from_wkt('boundary_wkt') }} as boundary
    from {{ ref('nyc_boroughs') }}
),

located as (
    select
        s.*,
        coalesce(b.borough, 'Outside NYC') as borough
    from snapshot as s
    left join boroughs as b
        on st_contains(b.boundary, {{ geography_point('s.longitude', 's.latitude') }})
),

final as (
    select
        {{ dbt_utils.generate_surrogate_key(['station_id', 'dbt_valid_from']) }} as station_key,
        station_id,
        short_name,
        station_name,
        latitude,
        longitude,
        cast(capacity as int64) as capacity,
        region_id,
        has_charging,
        borough,
        dbt_valid_from as valid_from,
        if(dbt_valid_to is null or dbt_valid_to >= timestamp '9999-12-31', timestamp '9999-12-31 23:59:59', dbt_valid_to) as valid_to,
        dbt_valid_to is null or dbt_valid_to >= timestamp '9999-12-31' as is_current,
        row_number() over (partition by station_id order by dbt_valid_from) as version_number
    from located
)

select
    station_key,
    station_id,
    short_name,
    station_name,
    latitude,
    longitude,
    capacity,
    region_id,
    has_charging,
    borough,
    valid_from,
    valid_to,
    is_current,
    version_number
from final
