-- Lost-demand estimate by borough (sum over the observed hours of week).
select
  borough,
  sum(est_lost_departures) as est_lost_departures,
  sum(est_blocked_arrivals) as est_blocked_arrivals,
  sum(minutes_empty) / nullif(sum(minutes_in_service), 0) as pct_time_empty,
  sum(minutes_full) / nullif(sum(minutes_in_service), 0) as pct_time_full
from marts.mart_demand_availability_gap
group by 1
