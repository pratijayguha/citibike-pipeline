{#-
  Grain: one row per station_id present in the MOST RECENT GBFS station_information poll.
  Source for snap_gbfs__stations. A station absent from the latest poll is deliberately
  missing here, so the snapshot (hard_deletes: invalidate) closes its current version.
  Latitude/longitude are rounded to 5 dp (~1 m) so GPS jitter does not create new versions.
  The row_number guard keeps one row per station even if the latest poll was loaded twice.
-#}
{{ config(materialized='ephemeral') }}

with latest_poll as (
    select max(polled_at) as polled_at
    from {{ ref('stg_gbfs__station_information') }}
),

latest as (
    select stations.*
    from {{ ref('stg_gbfs__station_information') }} as stations
    inner join latest_poll
        on stations.polled_at = latest_poll.polled_at
),

one_per_station as (
    select *
    from latest
    qualify row_number() over (partition by station_id order by loaded_at desc, source_file asc) = 1
)

select
    station_id,
    short_name,
    station_name,
    round(latitude, 5) as latitude,
    round(longitude, 5) as longitude,
    capacity,
    region_id,
    has_charging,
    polled_at
from one_per_station
