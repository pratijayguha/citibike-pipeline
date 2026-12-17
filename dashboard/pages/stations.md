---
title: Which stations are empty or full most often?
---

```sql fresh
select latest_slot_local, days_observed from citibike.freshness
```

Each dot is a station. Color shows the share of in-service time the station spent empty or full over the observed days (<Value data={fresh} column=days_observed /> so far, latest observation <Value data={fresh} column=latest_slot_local /> New York time).

```sql boroughs
select distinct borough from citibike.stations order by 1
```

<Dropdown data={boroughs} name=borough value=borough multiple=true selectAllByDefault=true title="Borough" />

<ButtonGroup name=metric>
  <ButtonGroupItem valueLabel="Share of time empty" value="pct_empty" default />
  <ButtonGroupItem valueLabel="Share of time full" value="pct_full" />
</ButtonGroup>

```sql by_station
select
  s.station_id, s.station_name, s.borough, s.latitude, s.longitude, s.capacity,
  sum(d.minutes_in_service) as minutes_in_service,
  sum(d.minutes_empty) / nullif(sum(d.minutes_in_service), 0) as pct_empty,
  sum(d.minutes_full) / nullif(sum(d.minutes_in_service), 0) as pct_full,
  (sum(d.minutes_empty) + sum(d.minutes_full)) / nullif(sum(d.minutes_in_service), 0) as pct_unavailable,
  case '${inputs.metric}' when 'pct_full' then sum(d.minutes_full) / nullif(sum(d.minutes_in_service), 0)
       else sum(d.minutes_empty) / nullif(sum(d.minutes_in_service), 0) end as "Share of in-service time"
from citibike.stations s
join citibike.station_day d using (station_id)
where s.borough in ${inputs.borough.value}
  and d.minutes_in_service > 0
group by all
```

<PointMap
  data={by_station}
  lat=latitude
  long=longitude
  value="Share of in-service time"
  valueFmt=pct0
  pointName=station_name
  colorPalette={['#e7e5e4','#fdba74','#c2410c','#7c2d12']}
  height=520
  basemap={'https://server.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Light_Gray_Base/MapServer/tile/{z}/{y}/{x}'}
  attribution="Tiles: Esri, HERE, Garmin, OpenStreetMap contributors"
  startingLat=40.72
  startingLong=-73.95
  startingZoom=11
  tooltipType=hover
  tooltip={[{id:'station_name', showColumnName:false, valueClass:'font-semibold'}, {id:'borough'}, {id:'pct_empty', fmt:'pct1'}, {id:'pct_full', fmt:'pct1'}]}
/>

## All stations

<DataTable data={by_station} search=true rows=15 rowShading=true>
  <Column id=station_name title="Station" />
  <Column id=borough title="Borough" />
  <Column id=capacity title="Docks" />
  <Column id=minutes_in_service title="In-service minutes" fmt=num0 />
  <Column id=pct_empty title="Time empty" fmt=pct1 contentType=colorscale colorScale={['#ffffff','#fdba74']} />
  <Column id=pct_full title="Time full" fmt=pct1 contentType=colorscale colorScale={['#ffffff','#93c5fd']} />
  <Column id=pct_unavailable title="Empty or full" fmt=pct1 />
</DataTable>

## How this is measured

Percentages are minutes empty (or full) divided by in-service minutes, summed over every day observed, from [`mart_station_day_availability`](https://github.com/pratijayguha/citibike-pipeline/blob/main/dbt/models/marts/availability/mart_station_day_availability.sql). Station coordinates and boroughs come from the current version of the station dimension, [`dim_station_current`](https://github.com/pratijayguha/citibike-pipeline/blob/main/dbt/models/marts/core/dim_station_current.sql). "Outside NYC" covers stations in the feed that sit beyond the five boroughs. With only a few hours of data, a station can read 100% empty after one empty hour; the numbers settle as days accumulate.
