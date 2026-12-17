---
title: Do stations run out of bikes or docks during rush hour?
---

```sql fresh
select latest_slot_local, days_observed from citibike.freshness
```

Rush hour is when a failed trip costs the most. This page counts empty and full stations on workdays between 7 and 10 am (AM) and 4 and 7 pm (PM), and prices them in estimated lost departures and blocked arrivals. Days of live data so far: <Value data={fresh} column=days_observed />; the latest observation is <Value data={fresh} column=latest_slot_local /> New York time.

```sql by_period
select
  pct_empty as "Share of time empty", pct_full as "Share of time full", * from (
select
  upper(rush_period) as period,
  count(distinct service_date) as days,
  count(distinct station_id) as stations,
  avg(case when had_stockout then 1.0 else 0.0 end) as share_station_periods_with_stockout,
  sum(minutes_empty) / nullif(sum(minutes_in_service), 0) as pct_empty,
  sum(minutes_full) / nullif(sum(minutes_in_service), 0) as pct_full,
  sum(est_lost_departures) as est_lost_departures,
  sum(est_blocked_arrivals) as est_blocked_arrivals,
  sum(est_lost_departures) / count(distinct service_date) as lost_per_day,
  sum(est_blocked_arrivals) / count(distinct service_date) as blocked_per_day
from citibike.rush_hour
group by 1
) order by period
```

## AM versus PM: share of in-service rush time empty and full

<BarChart
  data={by_period}
  x=period
  y={['Share of time empty','Share of time full']}
  type=grouped
  yFmt=pct1
  xAxisTitle="Rush period (workdays, New York time)"
  yAxisTitle="Share of in-service time"
  colorPalette={['#c2410c','#1d4ed8']}
/>

<DataTable data={by_period}>
  <Column id=period title="Period" />
  <Column id=days title="Workdays observed" />
  <Column id=share_station_periods_with_stockout title="Station-periods with a stockout" fmt=pct1 />
  <Column id=lost_per_day title="Est. lost departures per day" fmt=num0 />
  <Column id=blocked_per_day title="Est. blocked arrivals per day" fmt=num0 />
</DataTable>

```sql worst_stations
select
  station_name || ' (' || borough || ')' as station,
  upper(rush_period) as period,
  count(distinct service_date) as days,
  sum(minutes_empty) / nullif(sum(minutes_in_service), 0) as pct_empty,
  sum(minutes_full) / nullif(sum(minutes_in_service), 0) as pct_full,
  sum(est_lost_departures) as est_lost_departures,
  sum(est_blocked_arrivals) as est_blocked_arrivals,
  sum(est_lost_departures) / count(distinct service_date) as lost_per_day,
  sum(est_blocked_arrivals) / count(distinct service_date) as blocked_per_day
from citibike.rush_hour
group by all
having sum(minutes_in_service) >= 60
order by lost_per_day + blocked_per_day desc
limit 15
```

## The stations that cost the most riders in rush hour

Ranked by estimated lost departures plus blocked arrivals per workday. A station appears once per rush period.

<DataTable data={worst_stations} rows=15 search=true>
  <Column id=station title="Station" />
  <Column id=period title="Period" />
  <Column id=days title="Days" />
  <Column id=pct_empty title="Time empty" fmt=pct0 contentType=colorscale colorScale={['#ffffff','#fdba74']} />
  <Column id=pct_full title="Time full" fmt=pct0 contentType=colorscale colorScale={['#ffffff','#93c5fd']} />
  <Column id=lost_per_day title="Lost departures / day" fmt=num1 />
  <Column id=blocked_per_day title="Blocked arrivals / day" fmt=num1 />
</DataTable>

## How this is measured

- Source: [`mart_rush_hour_stockouts`](https://github.com/pratijayguha/citibike-pipeline/blob/main/dbt/models/marts/availability/mart_rush_hour_stockouts.sql), one row per station, workday and rush period. Weekends and US federal holidays are excluded. Windows are 07:00-10:00 and 16:00-19:00 New York time.
- Estimated lost departures: for each hour, the station's expected departures (same-season trip history for that weekday and hour) times the share of that hour the station was empty. Blocked arrivals use expected arrivals and the share of time full.
- These are estimates, not counts. They assume demand is spread evenly within the hour and ignore riders who walk to a neighbouring station. The expected demand comes from December to February trips, not from the live period, because the two do not overlap in time.
