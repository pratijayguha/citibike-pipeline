-- Expected system demand by day of week (1=Mon) and local hour: mean departures and arrivals per
-- calendar day over the baseline months (Dec, Jan, Feb) of trip history. Aggregated from
-- fct_station_hour_trips (12M rows) down to 168 rows.
with per_day as (
  select
    date(hour_start_local) as d,
    extract(hour from hour_start_local) as hour_of_day,
    sum(departures) as departures,
    sum(arrivals) as arrivals
  from marts.fct_station_hour_trips
  where extract(month from hour_start_local) in (12, 1, 2)
  group by 1, 2
)
select
  extract(dayofweek from d) as dow_sun1,
  mod(extract(dayofweek from d) + 5, 7) + 1 as day_of_week,
  hour_of_day,
  avg(departures) as avg_departures,
  avg(arrivals) as avg_arrivals,
  count(distinct d) as days_in_baseline
from per_day
group by 1, 2, 3
