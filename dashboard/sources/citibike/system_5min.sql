-- 5-minute system availability, local NYC time, last 14 local days.
select
  format_datetime('%Y-%m-%d %H:%M:%S', slot_start_local) as slot_local,
  service_date,
  minutes_observed, stations_in_service, stations_empty, stations_full,
  pct_stations_empty, pct_stations_full
from marts.mart_system_availability_5min
where service_date >= date_sub(current_date('America/New_York'), interval 14 day)
