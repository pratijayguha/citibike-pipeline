{#- Grain: one row per raw trip record (a ride_id can repeat if a file was loaded twice).
    Typed and renamed only. No dedupe / window function here on purpose: a QUALIFY in
    this view would stop BigQuery pushing filters on raw's partition column (started_at)
    and `_loaded_at` down to raw. fct_trips dedupes on ride_id.
    Raw started_at/ended_at are NYC wall-clock DATETIMEs; started_at_local/ended_at_local
    keep them as is. UTC timestamps default to the first occurrence of a repeated hour.
    A trip that appears to end before it starts can identify the second occurrence. -#}
{{ config(tags=['static']) }}

{%- set later_end = add_minutes('ended_at', 60) -%}

with source as (
    select * from {{ source('citibike', 'trips') }}
    {%- if target.name == 'ci' %}
    -- CI builds one month of trips (decision D15: keep CI cheap).
    where started_at >= datetime '{{ var("ci_trips_from") }}'
    {%- endif %}
),

renamed as (
    select
        ride_id,
        rideable_type,
        rideable_type = 'electric_bike' as is_ebike,
        member_casual as member_type,
        started_at as started_at_local,
        ended_at as ended_at_local,
        {{ nyc_local_to_utc('started_at') }} as started_at,
        {{ nyc_local_to_utc('ended_at') }} as ended_at,
        start_station_id as start_station_short_name,
        start_station_name,
        end_station_id as end_station_short_name,
        end_station_name,
        start_lat as start_latitude,
        start_lng as start_longitude,
        end_lat as end_latitude,
        end_lng as end_longitude,
        start_station_id is not null as has_start_station,
        end_station_id is not null as has_end_station,
        _source_month as source_month,
        _loaded_at as loaded_at
    from source
),

resolved as (
    select
        * {{ 'except' if target.type == 'bigquery' else 'exclude' }} (ended_at),
        case
            -- Moving the end by one hour must preserve its NYC wall-clock time and restore trip order.
            when
                ended_at < started_at
                and {{ later_end }} > started_at
                and {{ to_nyc_local(later_end) }} = ended_at_local
                then {{ later_end }}
            else ended_at
        end as ended_at
    from renamed
)

select
    ride_id,
    rideable_type,
    is_ebike,
    member_type,
    started_at_local,
    ended_at_local,
    started_at,
    ended_at,
    {{ seconds_between('started_at', 'ended_at') }} as duration_seconds,
    start_station_short_name,
    start_station_name,
    end_station_short_name,
    end_station_name,
    start_latitude,
    start_longitude,
    end_latitude,
    end_longitude,
    coalesce(start_station_short_name = end_station_short_name, false) as is_round_trip,
    has_start_station,
    has_end_station,
    source_month,
    loaded_at
from resolved
