---
title: How fresh is this data, and how does it get here?
---

```sql fresh
select latest_slot_local, latest_slot_utc, extracted_at, days_observed, first_day_text
from (select *, strftime(cast(first_service_date as date), '%Y-%m-%d') as first_day_text from citibike.freshness)
```

Every number on this site comes from the public Citi Bike GBFS feed, polled once a minute since 2026-12-16 and modelled in dbt on BigQuery. This page shows whether the polling is keeping up.

- Latest 5-minute slot in the marts: <Value data={fresh} column=latest_slot_local /> New York time
- Data extracted into this site: <Value data={fresh} column=extracted_at />
- Days observed: <Value data={fresh} column=days_observed />, first day <Value data={fresh} column=first_day_text />

```sql cov
select
  cast(hour_local as timestamp) as hour,
  minutes_polled_railway as "Railway poller",
  minutes_railway_missed_backup_polled as "Railway missed, PC backup polled",
  railway_expected_minutes - minutes_polled_railway - minutes_railway_missed_backup_polled as "No poll",
  60 - railway_expected_minutes as "Before Railway go-live"
from citibike.feed_coverage
order by hour
```

## Railway poller: minutes polled per complete hour

<BarChart
  data={cov}
  x=hour
  y={['Railway poller','Railway missed, PC backup polled','No poll','Before Railway go-live']}
  type=stacked
  yMax=60
  xAxisTitle="Hour (New York time)"
  yAxisTitle="Minutes of the hour"
  colorPalette={['#1d4ed8','#a3a3a3','#dc2626','#e7e5e4']}
  echartsOptions={{ useUTC: true }}
/>

Only complete hours are shown: the hour in progress appears once its last minute has been loaded. The Railway poller went live at 22:21 UTC on 2026-12-16 (17:21 New York); minutes before that are shown as "Before Railway go-live", when only the PC backup collector was polling. The manual Railway test polls before go-live (21:07, 21:17 and 22:19 UTC) are not counted as Railway coverage.

```sql cov_sum
select
  sum(minutes_polled_railway) / nullif(sum(railway_expected_minutes), 0) as railway_coverage,
  sum(minutes_missing_railway) as railway_missing_minutes,
  sum(case when railway_expected_minutes > 0 then 1 else 0 end) as railway_hours,
  avg(avg_stations_per_poll) as stations_per_poll
from citibike.feed_coverage
```

<BigValue data={cov_sum} value=railway_coverage title="Railway: share of minutes polled since go-live" fmt=pct1 />
<BigValue data={cov_sum} value=railway_missing_minutes title="Railway: minutes missed since go-live" fmt=num0 />
<BigValue data={cov_sum} value=railway_hours title="Complete hours since go-live" fmt=num0 />
<BigValue data={cov_sum} value=stations_per_poll title="Stations per poll" fmt=num0 />

```sql cov_table
select
  hour_local as "Hour (New York)",
  minutes_polled_railway as "Railway minutes",
  railway_expected_minutes as "Expected",
  minutes_polled_pc_backup as "PC backup minutes",
  railway_test_files as "Pre-go-live test files"
from citibike.feed_coverage
order by hour_local desc
```

<DataTable data={cov_table} rows=24 />

## How the data gets here

The poller reads the GBFS station_status feed every 60 seconds (a Railway service, with a backup collector on a home PC polling at a different second so the two can be told apart). Each poll is a gzipped JSON file in Google Cloud Storage, loaded into BigQuery. dbt turns the raw snapshots into minute-grain availability, then hourly and daily marts, joined to station history and to Citi Bike trip files for demand. Evidence queries the marts and builds this static site.

GBFS feed, then Railway poller, then GCS, then BigQuery, then dbt, then Evidence.

Code, models and design notes: [github.com/pratijayguha/citibike-pipeline](https://github.com/pratijayguha/citibike-pipeline).

## How this is measured

Coverage is from [`mart_feed_coverage_hour`], rebuilt every hour(https://github.com/pratijayguha/citibike-pipeline/blob/main/dbt/models/marts/availability/mart_feed_coverage_hour.sql): for each hour, how many of its 60 minutes had at least one station_status poll, split by the second of the minute the poll landed on (Railway at about :30, PC backup near :05). Railway coverage counts from go-live; the hour in progress is left out. Hours before the first poll are not shown. Gaps lower every availability figure's sample size but do not bias percentages, since those divide by observed minutes.
