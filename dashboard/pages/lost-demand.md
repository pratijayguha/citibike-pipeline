---
title: When is the most demand lost to empty and full stations?
---

```sql fresh
select latest_slot_local, days_observed from citibike.freshness
```

Expected demand comes from trip history; availability comes from the live feed. Multiplying the two gives an estimate of the trips that did not happen because a station was empty (lost departures) or full (blocked arrivals). Days of live data so far: <Value data={fresh} column=days_observed />, latest observation <Value data={fresh} column=latest_slot_local /> New York time.

<Alert status=warning>
Cells are only filled for hours of the week the live feed has already seen. With a few hours of data most of the grid is blank; it fills in as each weekday and hour is observed.
</Alert>

```sql grid
with cells as (
  select d as day_of_week, h as hour_of_day from generate_series(1, 7) t(d), generate_series(0, 23) u(h)
)
select
  case c.day_of_week when 1 then 'Mon' when 2 then 'Tue' when 3 then 'Wed' when 4 then 'Thu' when 5 then 'Fri' when 6 then 'Sat' else 'Sun' end as day_name,
  c.day_of_week,
  lpad(cast(c.hour_of_day as varchar), 2, '0') || 'h' as hour_label,
  g.est_lost_departures
from cells c
left join citibike.demand_gap_hour_of_week g using (day_of_week, hour_of_day)
order by c.day_of_week, c.hour_of_day
```

## Estimated lost departures by day of week and hour (whole system)

<Heatmap
  data={grid}
  x=hour_label
  y=day_name
  ySort=day_of_week
  ySortOrder=asc
  value=est_lost_departures
  valueFmt=num0
  xAxisTitle="Hour of day (New York time)"
  yAxisTitle="Day of week"
  xAxisPosition=bottom
  colorScale={['#f5f5f4','#c2410c']}
  nullsZero=false
  valueLabels=false
  cellHeight=34
/>

Each cell is the estimated number of lost departures in that hour of an average week, across all stations: expected departures times the share of observed time the station was empty in that hour of the week. A cell seen once is based on one hour of observation per station, so early values are noisy.

```sql totals
select
  sum(est_lost_departures) as lost,
  sum(est_blocked_arrivals) as blocked,
  sum(minutes_empty) / nullif(sum(minutes_in_service), 0) as pct_empty,
  sum(minutes_full) / nullif(sum(minutes_in_service), 0) as pct_full
from citibike.demand_gap_hour_of_week
```

<BigValue data={totals} value=lost title="Est. lost departures per week, observed hours of week" fmt=num0 />
<BigValue data={totals} value=blocked title="Est. blocked arrivals per week, observed hours of week" fmt=num0 />

## Where the loss falls, by borough

```sql boro
select borough, est_lost_departures as "Lost departures", est_blocked_arrivals as "Blocked arrivals"
from citibike.demand_gap_borough
where est_lost_departures > 0 or est_blocked_arrivals > 0
order by 2 desc
```

<BarChart
  data={boro}
  x=borough
  y={['Lost departures','Blocked arrivals']}
  type=grouped
  yAxisTitle="Estimated trips per week (observed hours of week)"
  yFmt=num0
  xAxisTitle="Borough"
  colorPalette={['#c2410c','#1d4ed8']}
/>

## Expected demand: departures by hour of week

```sql demand
select
  case day_of_week when 1 then 'Mon' when 2 then 'Tue' when 3 then 'Wed' when 4 then 'Thu' when 5 then 'Fri' when 6 then 'Sat' else 'Sun' end as day_name,
  day_of_week,
  lpad(cast(hour_of_day as varchar), 2, '0') || 'h' as hour_label,
  avg_departures
from citibike.demand_history
order by day_of_week, hour_of_day
```

<Heatmap
  data={demand}
  x=hour_label
  y=day_name
  ySort=day_of_week
  ySortOrder=asc
  value=avg_departures
  valueFmt=num0
  xAxisTitle="Hour of day (New York time)"
  yAxisTitle="Day of week"
  xAxisPosition=bottom
  colorScale={['#f5f5f4','#525252']}
  valueLabels=false
  cellHeight=34
/>

Mean system-wide departures per hour in December to February trip history. Live data and trip history do not overlap in time: the live feed starts on 2026-12-16 and the published trip files run from December 2025 to November 2026. So the demand side of the estimate uses the same season a year earlier as a stand-in for this winter. If demand this winter differs from last winter, the estimates scale with it.

## How this is measured

- Source: [`mart_demand_availability_gap`](https://github.com/pratijayguha/citibike-pipeline/blob/main/dbt/models/marts/demand/mart_demand_availability_gap.sql), one row per station, day of week and local hour. Estimated lost departures are expected departures times the share of the hour the station was empty; blocked arrivals use arrivals and time full.
- Expected demand is the mean number of trips per station, weekday and hour over December, January and February trip history, aggregated from [`fct_station_hour_trips`](https://github.com/pratijayguha/citibike-pipeline/blob/main/dbt/models/marts/core/fct_station_hour_trips.sql).
- The estimate assumes even demand within the hour and no substitution to nearby stations, so treat it as an order of magnitude, not a count.
