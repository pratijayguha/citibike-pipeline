{#- Decision D28 data alert. WARNS (does not fail) when the GBFS 1.1 ebikes_at_stations feed starts returning stations
    in any poll of the last 7 days. That is the signal to model e-bike battery data (unnest stations_json, add a
    staging model and a mart). Expected to pass (return no rows) while the feed is empty. Tiny table, cheap. -#}
{{ config(severity='warn') }}

select
    polled_at,
    station_count,
    source_file
from {{ ref('stg_gbfs__ebikes_at_stations') }}
where polled_at >= timestamp_sub(current_timestamp(), interval 7 day)
    and station_count > 0
