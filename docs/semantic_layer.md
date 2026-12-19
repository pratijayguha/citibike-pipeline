# Semantic layer (MetricFlow)

Defined in `dbt/models/semantic/` (`_semantic_models.yml`, `metrics.yml`). YAML only, no extra models.
Uses the existing time spines (`metricflow_time_spine`, `metricflow_time_spine_hour`).

## Semantic models

| Semantic model | Source | Agg time | Notes |
|---|---|---|---|
| `station_day_availability` | mart_station_day_availability | service_date (day) | entities `station_day` (primary, composite), `station` (foreign) |
| `station_hour_availability` | fct_station_availability_hour | hour_start (hour) | dims `hour_of_day` (NY), `is_weekend`; measures prefixed `hourly_` |
| `trips` | fct_trips | started_at (day) | `started_at` is the New York date (`start_date_local`); entities `ride`, `station_short_name` (start station short_name, NOT station_id), `end_station` (end station short_name); `start_day` (calendar), `start_weather` (hour of the start); dims `start_hour` (NY), `is_weekend` (NY) |
| `trip_ends` | fct_trips | ended_at (day) | the same trips by the New York date they ended; entity `station_short_name` is the end station |
| `stations` | dim_station_current | none | entities `station` (primary), `station_short_name` (unique); dims borough, station_name, has_charging, capacity_bucket |
| `end_stations` | dim_station_current | none | entity `end_station` (primary, short_name): the same stations, joined to where a trip ended; dims end_borough, end_station_name |
| `calendar` | dim_date | none | entity `start_day`; dims day_name, is_workday, holiday_name |
| `weather` | dim_weather_hour | none | entity `start_weather`; dims temperature_c, is_precipitating |
| `rebalancing_events` | fct_rebalancing_events | event_at (day) | `event_at` is the New York date (`event_date`); event_type dimension |
| `rush_hour_stockouts` | mart_rush_hour_stockouts | service_date (day) | dim `rush_period`; entity `station_rush_day` is the primary |

`mart_demand_availability_gap` is not modelled: it is an hour-of-week profile with no date column, and MetricFlow
measures need an aggregation time dimension. Lost-demand metrics come from `rush_hour_stockouts` instead.

## Metrics

- Availability: `minutes_empty`, `minutes_full`, `minutes_unavailable`, `minutes_in_service`, `pct_time_empty`, `pct_time_full`,
  `pct_time_unavailable`, `minutes_without_ebikes`, `pct_time_without_ebikes`, `station_days`, `station_days_with_empty_minutes`, `sla_station_days`, `availability_sla_rate` (share of station-days meeting the 95% SLA)
- Trips: `trips`, `trips_ended`, `net_departures` (derived: started minus ended), `ebike_trips`, `member_trips`, `valid_trips`, `total_ride_minutes`, `ebike_share`, `member_share`
- Rebalancing: `rebalancing_events`, `bikes_moved_by_rebalancing`
- Lost demand: `est_lost_departures`, `est_blocked_arrivals`, `riders_affected` (derived sum)

Saved queries: `daily_system_availability`, `availability_by_borough`, `ebike_share_monthly`.

Not included: week-over-week trips growth. The offset-window derived metric failed warehouse validation on BigQuery
(DATETIME vs TIMESTAMP comparison, because `fct_trips.started_at` is a timestamp).

Not included either: the median trip length. MetricFlow only renders an approximate median on BigQuery, and against an
exact one it was 2 to 3% off, more for stations with few trips.

## Querying

`mf` hardcodes `target/semantic_manifest.json` and runs its warehouse queries with the profile's default target, so:

    cd dbt
    export GOOGLE_APPLICATION_CREDENTIALS=~/.config/citibike/gcp-sa.json DBT_PROFILES_DIR=.
    ../.venv/bin/dbt parse --target prod      # refresh target/semantic_manifest.json with prod relation names
    DBT_TARGET=prod ../.venv/bin/mf validate-configs
    DBT_TARGET=prod ../.venv/bin/mf query --metrics pct_time_empty,availability_sla_rate --group-by metric_time__day
    DBT_TARGET=prod ../.venv/bin/mf query --saved-query ebike_share_monthly
    ../.venv/bin/mf list metrics

Dimension names are prefixed by entity: `station__borough`, `station_short_name__borough` (trips by start-station borough),
`station_rush_day__rush_period`.

## Example outputs (prod, 2026-12-16)

    $ mf query --metrics pct_time_empty,availability_sla_rate --group-by metric_time__day
    metric_time__day       pct_time_empty    availability_sla_rate
    2026-12-16T00:00:00         0.0942074                 0.710996

    $ mf query --metrics trips,ebike_share,member_share --group-by metric_time__month   (excerpt)
    metric_time__month      trips    ebike_share    member_share
    2026-06-01          5375762       0.721324        0.794445
    2026-07-01          4992668       0.734969        0.795339
    2026-11-01          3737372       0.736145        0.840934

    $ mf query --metrics pct_time_empty,pct_time_full --group-by station__borough
    station__borough      pct_time_empty    pct_time_full
    Queens                     0.0928905        0.0859064
    Bronx                      0.172429         0.018883
    Outside NYC                0.0849094        0.019011
    Brooklyn                   0.0971647        0.0680854
    Manhattan                  0.0513103        0.0352306
