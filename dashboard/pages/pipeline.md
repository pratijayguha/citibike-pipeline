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
  minutes_polled - minutes_polled_railway as "PC backup only",
  minutes_missing as "Missing",
  minutes_polled
from citibike.feed_coverage
order by hour
```

## Minutes polled per hour, by source

<BarChart
  data={cov}
  x=hour
  y={['Railway poller','PC backup only','Missing']}
  type=stacked
  yMax=60
  xAxisTitle="Hour (New York time)"
  yAxisTitle="Minutes of the hour"
  colorPalette={['#1d4ed8','#a3a3a3','#e7e5e4']}
  echartsOptions={{ useUTC: true }}
/>

Each minute is counted once. "PC backup only" is minutes the backup polled but Railway did not; "Missing" is minutes with no poll from either source.

```sql cov_sum
select
  sum(minutes_polled) / sum(60.0) as coverage,
  sum(minutes_missing) as missing_minutes,
  count(*) as hours,
  avg(avg_stations_per_poll) as stations_per_poll
from citibike.feed_coverage
where minutes_polled > 0
```

<BigValue data={cov_sum} value=coverage title="Share of minutes polled, hours with any data" fmt=pct1 />
<BigValue data={cov_sum} value=stations_per_poll title="Stations per poll" fmt=num0 />
<BigValue data={cov_sum} value=hours title="Hours with data" fmt=num0 />

## How the data gets here

The poller reads the GBFS station_status feed every 60 seconds (a Railway service, with a backup collector on a home PC polling at a different second so the two can be told apart). Each poll is a gzipped JSON file in Google Cloud Storage, loaded into BigQuery. dbt turns the raw snapshots into minute-grain availability, then hourly and daily marts, joined to station history and to Citi Bike trip files for demand. Evidence queries the marts and builds this static site.

GBFS feed, then Railway poller, then GCS, then BigQuery, then dbt, then Evidence.

Code, models and design notes: [github.com/pratijayguha/citibike-pipeline](https://github.com/pratijayguha/citibike-pipeline).

## How this is measured

Coverage is from [`mart_feed_coverage_hour`](https://github.com/pratijayguha/citibike-pipeline/blob/main/dbt/models/marts/availability/mart_feed_coverage_hour.sql): for each hour, how many of its 60 minutes had at least one station_status poll, split by the second of the minute the poll landed on (Railway at about :30, PC backup near :05). Hours before the first poll are not shown. Gaps lower every availability figure's sample size but do not bias percentages, since those divide by observed minutes.
