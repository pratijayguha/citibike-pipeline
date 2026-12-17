---
title: Where should rebalancing trucks go, and did rebalancing work?
---

```sql fresh
select latest_slot_local, days_observed from citibike.freshness
```

Trucks and valets move bikes from full stations to empty ones. This page ranks the stations where a move would help the most riders, and checks whether stations were less empty after a drop-off. Days of live data so far: <Value data={fresh} column=days_observed />, latest observation <Value data={fresh} column=latest_slot_local /> New York time.

```sql need
select
  need_rank, station_name, borough, recommended_action, rush_pattern,
  riders_affected_per_week, est_lost_departures_per_week, est_blocked_arrivals_per_week,
  pct_time_empty, pct_time_full, weekday_am_net_flow, weekday_pm_net_flow,
  rebalancing_events_per_day, days_observed
from citibike.rebalancing_need
where riders_affected_per_week > 0
order by need_rank
```

## Stations where a truck helps the most riders per week

<DataTable data={need} rows=15 search=true>
  <Column id=need_rank title="Rank" />
  <Column id=station_name title="Station" />
  <Column id=borough title="Borough" />
  <Column id=recommended_action title="Action" />
  <Column id=rush_pattern title="Rush pattern" />
  <Column id=riders_affected_per_week title="Riders affected / week" fmt=num1 contentType=colorscale colorScale={['#ffffff','#fdba74']} />
  <Column id=pct_time_empty title="Time empty" fmt=pct0 />
  <Column id=pct_time_full title="Time full" fmt=pct0 />
  <Column id=weekday_am_net_flow title="Net flow AM rush (bikes)" fmt=num1 />
  <Column id=weekday_pm_net_flow title="Net flow PM rush (bikes)" fmt=num1 />
</DataTable>

```sql actions
select recommended_action as action, count(*) as stations, sum(riders_affected_per_week) as riders
from citibike.rebalancing_need
group by 1 order by 3 desc
```

## Riders affected per week, by recommended action

<BarChart
  data={actions}
  x=action
  y=riders
  yFmt=num0
  xAxisTitle="Recommended action"
  yAxisTitle="Estimated riders affected per week"
  colorPalette={['#525252']}
/>

```sql patterns
select rush_pattern, count(*) as stations
from citibike.rebalancing_need
group by 1 order by 2 desc
```

<DataTable data={patterns}>
  <Column id=rush_pattern title="Weekday rush pattern from trip history" />
  <Column id=stations title="Stations" />
</DataTable>

"Stock before AM rush" means trip history says the station loses at least one bike net during the morning rush, so it should start the morning well stocked. "Clear before" is the opposite: the station fills.

## Inferred rebalancing events

```sql events_summary
select
  event_type as type,
  count(*) as events,
  sum(bikes_moved) as bikes_moved,
  avg(bikes_moved) as avg_bikes_per_event
from citibike.rebalancing_events
group by 1
```

```sql events
select
  event_local, event_type, station_name, borough, bikes_before, bikes_after, bikes_moved
from citibike.rebalancing_events
order by event_local desc
```

<DataTable data={events_summary}>
  <Column id=type title="Type" />
  <Column id=events title="Events" />
  <Column id=bikes_moved title="Bikes moved" />
  <Column id=avg_bikes_per_event title="Mean bikes per event" fmt=num1 />
</DataTable>

<DataTable data={events} rows=10 search=true>
  <Column id=event_local title="New York time" />
  <Column id=event_type title="Type" />
  <Column id=station_name title="Station" />
  <Column id=borough title="Borough" />
  <Column id=bikes_before title="Bikes before" />
  <Column id=bikes_after title="Bikes after" />
</DataTable>

## Did rebalancing work? Empty minutes before and after a drop-off

```sql effect
select
  count(*) as drop_offs,
  avg(empty_minutes_hour_before) as avg_empty_before,
  avg(empty_minutes_hour_after) as avg_empty_after,
  sum(case when empty_minutes_hour_before > 0 then 1 else 0 end) as drop_offs_after_empty_time
from citibike.rebalancing_events
where event_type = 'drop_off' and observed_minutes_before >= 30 and observed_minutes_after >= 30
```

```sql effect_long
select 'Hour before' as window, avg_empty_before as minutes from ${effect}
union all select 'Hour after', avg_empty_after from ${effect}
```

<BarChart
  data={effect_long}
  x=window
  y=minutes
  yFmt=num1
  xAxisTitle="Window around a drop-off"
  yAxisTitle="Mean empty minutes at the station"
  colorPalette={['#c2410c']}
  sort=false
/>

Drop-offs with at least 30 observed minutes on each side: <Value data={effect} column=drop_offs />. Of those, <Value data={effect} column=drop_offs_after_empty_time /> followed some empty time in the hour before. Drop-offs usually go to stations that were not yet empty, so the average before value is small and the comparison says little until there are many events; use it once a few hundred drop-offs have accumulated.

## How this is measured

- Need ranking: [`mart_rebalancing_need`](https://github.com/pratijayguha/citibike-pipeline/blob/main/dbt/models/marts/demand/mart_rebalancing_need.sql). Riders affected per week is estimated lost departures plus blocked arrivals (see the lost-demand page). Action is "add bikes" when lost departures dominate and "clear docks" when blocked arrivals do. Net flow is mean arrivals minus departures per weekday during the rush, from trip history.
- Events: [`fct_rebalancing_events`](https://github.com/pratijayguha/citibike-pipeline/blob/main/dbt/models/marts/core/fct_rebalancing_events.sql). A jump of several bikes between consecutive reports, at a station in full service and not explained by dock or bike outages, is treated as a truck or valet. This is an inference: group rides and large returns can look the same, and small top-ups are missed.
- Before and after: empty minutes in the 60 minutes on either side of each drop-off, from minute-grain availability. Events with less than 30 observed minutes on either side are left out.
