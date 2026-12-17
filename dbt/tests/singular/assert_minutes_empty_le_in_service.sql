{#- is_empty requires is_installed and is_renting, exactly like is_in_service, so a station-day can never have more
    empty minutes than in-service minutes. (minutes_full is not compared: is_full uses is_returning, not is_renting.) -#}
select
    station_id,
    service_date,
    minutes_empty,
    minutes_in_service
from {{ ref('mart_station_day_availability') }}
where minutes_empty > minutes_in_service
