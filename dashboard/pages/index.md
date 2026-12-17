---
title: Where and when do Citi Bike stations fail riders?
sidebar_position: 1
---

```sql fresh
select
  latest_slot_local, extracted_at, days_observed, cast(latest_service_date as date) as latest_day,
  cast(first_service_date as date) as first_day
from citibike.freshness
```

A Citi Bike station fails a rider when it is empty (no bike to take) or full (no dock to return to). This page tracks how often that happens across the public Citi Bike GBFS feed, about 2,500 stations, polled every minute.

<Alert status=info>
Live data has been collected since 2026-12-16. Days observed so far: <Value data={fresh} column=days_observed />. Latest observation: <Value data={fresh} column=latest_slot_local /> New York time. Data extracted <Value data={fresh} column=extracted_at />. The "today" figures cover only the hours collected so far.
</Alert>

```sql kpi
with d as (
  select * from citibike.station_day where minutes_in_service > 0
),
latest as (select max(service_date) as d from d),
today as (
  select
    sum(minutes_empty) / sum(minutes_in_service) as pct_empty,
    sum(minutes_full) / sum(minutes_in_service) as pct_full,
    avg(case when meets_availability_sla then 1.0 else 0.0 end) as sla_share,
    count(*) as stations
  from d where service_date = (select d from latest)
),
yday as (
  select avg(case when meets_availability_sla then 1.0 else 0.0 end) as sla_share_prev
  from d where service_date = (select d - interval 1 day from latest)
)
select t.*, y.sla_share_prev, (select d from latest) as latest_day
from today t, yday y
```

<BigValue data={kpi} value=pct_empty title="Station-time empty, latest day" fmt=pct1 />
<BigValue data={kpi} value=pct_full title="Station-time full, latest day" fmt=pct1 />
<BigValue data={kpi} value=sla_share title="Stations meeting 95% SLA, latest day" fmt=pct1 />
<BigValue data={kpi} value=sla_share_prev title="Stations meeting 95% SLA, previous day" fmt=pct1 />

```sql sys
select
  cast(slot_local as timestamp) as slot,
  pct_stations_empty as "Stations empty",
  pct_stations_full as "Stations full"
from citibike.system_5min
order by slot
```

## Share of in-service stations that are empty or full, every 5 minutes

<LineChart
  data={sys}
  x=slot
  y={['Stations empty','Stations full']}
  yFmt=pct1
  xAxisTitle="New York local time"
  yAxisTitle="Share of in-service stations"
  colorPalette={['#c2410c','#1d4ed8']}
  yMin=0
  echartsOptions={{ useUTC: true }}
/>

```sql worst
select
  station_name || ' (' || borough || ')' as station,
  pct_time_empty as "Empty",
  pct_time_full as "Full",
  minutes_in_service
from citibike.station_day
where service_date = (select max(service_date) from citibike.station_day)
  and minutes_in_service >= 60
order by (minutes_empty + minutes_full) / minutes_in_service desc, minutes_in_service desc
limit 10
```

## The 10 stations with the largest share of time empty or full, latest day

<BarChart
  data={worst}
  x=station
  y={['Empty','Full']}
  swapXY=true
  type=grouped
  yFmt=pct0
  xAxisTitle="Station"
  yAxisTitle="Share of in-service time"
  colorPalette={['#c2410c','#1d4ed8']}
  chartAreaHeight={360}
  sort=false
/>

A station can be empty and full at once (no bikes and no free docks, for example when docks are out of service), so the two bars are not additive. Only stations with at least 60 in-service minutes observed are ranked, so early in the day the list is noisy. See the [Stations](stations) page for all of them.

## How this is measured

- Empty means zero bikes available at the station; full means zero docks available. Percentages divide by in-service minutes: a closed or not-renting station is closed, not failing riders. Source: [`mart_station_day_availability`](https://github.com/pratijayguha/citibike-pipeline/blob/main/dbt/models/marts/availability/mart_station_day_availability.sql).
- The 95% SLA: a station meets it on a day when the minutes it was empty or full (each minute counted once) are under 5% of its in-service minutes. The KPI divides by stations with any in-service minutes that day.
- The line chart uses 5-minute averages across the system, from [`mart_system_availability_5min`](https://github.com/pratijayguha/citibike-pipeline/blob/main/dbt/models/marts/availability/mart_system_availability_5min.sql), converted to New York time.
