{#- Grain: one row per UTC hour present in stg_weather__hourly.
    Derived flags: is_precipitating (precipitation_mm > 0.1), is_snowing (snowfall_cm > 0),
    temp_band by temperature_c, weather_label from the WMO weather_code. -#}
select
    observed_at,
    observed_hour_local,
    temperature_c,
    apparent_temperature_c,
    precipitation_mm,
    rain_mm,
    snowfall_cm,
    wind_speed_kmh,
    wind_gusts_kmh,
    weather_code,
    cloud_cover_pct,
    relative_humidity_pct,
    coalesce(precipitation_mm > 0.1, false) as is_precipitating,
    coalesce(snowfall_cm > 0, false) as is_snowing,
    case
        when temperature_c is null then null
        when temperature_c < 0 then 'freezing'
        when temperature_c < 10 then 'cold'
        when temperature_c < 20 then 'mild'
        when temperature_c < 28 then 'warm'
        else 'hot'
    end as temp_band,
    case
        when weather_code in (0, 1) then 'clear'
        when weather_code in (2, 3) then 'cloudy'
        when weather_code in (45, 48) then 'fog'
        when weather_code between 51 and 57 then 'drizzle'
        when weather_code between 61 and 67 or weather_code between 80 and 82 then 'rain'
        when weather_code between 71 and 77 or weather_code in (85, 86) then 'snow'
        when weather_code between 95 and 99 then 'thunderstorm'
        else 'other'
    end as weather_label,
    source
from {{ ref('stg_weather__hourly') }}
