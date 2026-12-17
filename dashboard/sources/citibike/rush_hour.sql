-- Station x workday x rush period (am/pm), last 60 days. Only periods with some observed time.
select
  r.station_id, s.station_name, s.borough, r.service_date, r.rush_period,
  r.hours_observed, r.minutes_in_service, r.minutes_empty, r.minutes_full,
  r.pct_time_empty, r.pct_time_full, r.had_stockout,
  r.expected_departures, r.expected_arrivals, r.est_lost_departures, r.est_blocked_arrivals
from marts.mart_rush_hour_stockouts as r
left join marts.dim_station_current as s using (station_id)
where r.service_date >= date_sub(current_date('America/New_York'), interval 60 day)
  and r.minutes_in_service > 0
