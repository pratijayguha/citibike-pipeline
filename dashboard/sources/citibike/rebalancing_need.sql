-- One row per current station: ranked rebalancing need.
select
  station_id, short_name, station_name, borough, latitude, longitude, capacity, days_observed,
  pct_time_empty, pct_time_full, rush_pct_time_empty, rush_pct_time_full,
  weekday_am_net_flow, weekday_pm_net_flow, expected_daily_departures,
  est_lost_departures_per_week, est_blocked_arrivals_per_week, riders_affected_per_week,
  rebalancing_drop_offs, rebalancing_pick_ups, rebalancing_events_per_day,
  recommended_action, rush_pattern, need_rank
from marts.mart_rebalancing_need
