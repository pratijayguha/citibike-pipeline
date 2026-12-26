{#- Grain: one row per (station_id, last_reported) = one distinct station report.
    Both feeds (Railway poller and PC backup) and repeated polls of an unchanged
    report collapse here; this is the dedupe key from decision D10. The first poll
    that saw the report is kept. No date filter here: is_incremental() is always false in
    an ephemeral model, so the calling model must limit its own output (D36). -#}
{{ config(materialized='ephemeral') }}

select
    station_id,
    last_reported_at,
    min(polled_at) as first_polled_at,
    min_by(bikes_available, polled_at) as bikes_available,
    min_by(ebikes_available, polled_at) as ebikes_available,
    min_by(bikes_disabled, polled_at) as bikes_disabled,
    min_by(docks_available, polled_at) as docks_available,
    min_by(docks_disabled, polled_at) as docks_disabled,
    logical_and(is_installed and is_renting and is_returning) as is_fully_in_service
from {{ ref('stg_gbfs__station_status') }}
where last_reported_at is not null
group by 1, 2
