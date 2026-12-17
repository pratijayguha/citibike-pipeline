-- Inferred truck events, last 60 local days.
select
  e.rebalancing_event_id, e.station_id, s.station_name, s.borough,
  format_datetime('%Y-%m-%d %H:%M:%S', e.event_at_local) as event_local,
  e.event_date, e.event_type, e.bikes_before, e.bikes_after, e.bikes_moved,
  e.empty_minutes_hour_before, e.empty_minutes_hour_after,
  e.full_minutes_hour_before, e.full_minutes_hour_after,
  e.observed_minutes_before, e.observed_minutes_after
from marts.fct_rebalancing_events as e
left join marts.dim_station_current as s using (station_id)
where e.event_date >= date_sub(current_date('America/New_York'), interval 60 day)
