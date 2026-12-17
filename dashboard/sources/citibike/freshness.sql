-- Latest observation times, as-of stamps for every page.
select
  (select max(slot_start) from marts.mart_system_availability_5min) as latest_slot_utc,
  format_datetime('%Y-%m-%d %H:%M', (select max(slot_start_local) from marts.mart_system_availability_5min)) as latest_slot_local,
  (select max(service_date) from marts.mart_station_day_availability) as latest_service_date,
  (select min(service_date) from marts.mart_station_day_availability) as first_service_date,
  (select count(distinct service_date) from marts.mart_station_day_availability) as days_observed,
  format_timestamp('%Y-%m-%d %H:%M UTC', current_timestamp()) as extracted_at
