-- System-wide lost-demand estimate by day of week (1=Mon) and local hour.
select
  day_of_week, hour_of_day,
  sum(est_lost_departures) as est_lost_departures,
  sum(est_blocked_arrivals) as est_blocked_arrivals,
  sum(expected_departures) as expected_departures,
  sum(minutes_empty) as minutes_empty,
  sum(minutes_full) as minutes_full,
  sum(minutes_in_service) as minutes_in_service,
  max(observed_hours) as max_observed_hours,
  sum(observed_hours) as station_hours_observed
from marts.mart_demand_availability_gap
group by 1, 2
