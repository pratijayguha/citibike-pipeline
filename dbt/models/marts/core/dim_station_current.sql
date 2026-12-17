{#-
  Grain: one row per station_id, current version only (is_current), from dim_station.
  Convenience for marts and the dashboard. Stations removed from the feed are absent.
-#}
{{ config(materialized='table') }}

select
    station_id,
    short_name,
    station_name,
    latitude,
    longitude,
    capacity,
    region_id,
    has_charging,
    borough,
    valid_from
from {{ ref('dim_station') }}
where is_current
