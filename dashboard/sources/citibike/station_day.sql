-- Station x local day availability, last 60 days (about 2.5k rows per day).
select
  a.station_id, s.station_name, s.borough, s.latitude, s.longitude, s.capacity,
  a.service_date, a.minutes_observed, a.minutes_in_service, a.minutes_empty, a.minutes_full,
  a.minutes_ebike_empty, a.pct_time_empty, a.pct_time_full, a.meets_availability_sla
from marts.mart_station_day_availability as a
left join marts.dim_station_current as s using (station_id)
where a.service_date >= date_sub(current_date('America/New_York'), interval 60 day)
