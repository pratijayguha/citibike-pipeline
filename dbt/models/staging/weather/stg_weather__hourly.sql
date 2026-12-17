{#- Grain: one row per UTC hour (observed_at).
    raw.weather_hourly is append-only and can hold an hour from several fetches
    (archive and forecast); keep the archive row, else the latest forecast fetch.
    A window function is fine here: the table is tiny. -#}

with source as (
    select * from {{ source('weather', 'weather_hourly') }}
),

deduped as (
    select *
    from source
    -- Prefer the reanalysis archive over forecast-model hours, then the latest fetch.
    qualify row_number() over (
        partition by observed_at_utc
        order by case when source = 'archive' then 0 else 1 end asc, _fetched_at desc
    ) = 1
)

select
    observed_at_utc as observed_at,
    {{ to_nyc_local('observed_at_utc') }} as observed_hour_local,
    temperature_2m as temperature_c,
    apparent_temperature as apparent_temperature_c,
    precipitation as precipitation_mm,
    rain as rain_mm,
    snowfall as snowfall_cm,
    wind_speed_10m as wind_speed_kmh,
    wind_gusts_10m as wind_gusts_kmh,
    weather_code,
    cloud_cover as cloud_cover_pct,
    relative_humidity_2m as relative_humidity_pct,
    source
from deduped
