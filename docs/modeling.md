# Modeling notes

Each model's grain and the choices behind it, written the way an interviewer would probe them. For the architecture, see [`DESIGN.md`](DESIGN.md); for the decision log, see [`decisions.md`](decisions.md).

## Facts

### `fct_station_availability_minute`: periodic snapshot
**Grain:** one row per station per UTC minute in which the station appeared in at least one poll.

- **Why minute grain, when marts report on 5-minute and hourly grids?** "Minutes empty" is the core KPI, and the feed is polled every 60 s. Storing the finest grain the source supports means every coarser grid (5-min, hour, day, hour of week) is a GROUP BY and never a re-derivation. It also keeps the rollup reconciliation test honest: hourly `minutes_observed` must equal the minute row count.
- **Why not impute minutes with no poll?** A missing minute means the pipeline didn't look, not that the station was in some state. Coverage is measured instead (`mart_feed_coverage_hour`, `observed_share_of_day`), and every share uses observed minutes. Forward-filling would quietly inflate either "available" or "empty".
- **Two feeds poll the same minute. Which row wins?** Within a batch, the latest poll in the minute wins. Across batches, the first row loaded for a minute stays (insert-only, D17). At minute grain the PC's :05 poll and Railway's :30 poll are equivalent observations of the same minute, and making the rule "replace if later" would cost a partition-rewriting MERGE every hour.
- **How is it incremental, and what happens to late data?** The watermark is `max(loaded_at)`: load time, not event time. A backup-feed file that arrives 40 minutes late has a new `_loaded_at`, so the next run picks it up even though its `polled_at` is old. Polls older than `merge_window_days` (3) need an explicit `backfill_from` run. That bound exists so the anti-join against the target stays inside a few partitions.
- **Why resolve watermarks in Jinja instead of a subquery?** BigQuery prunes partitions and clustered blocks only for constant predicates. `where loaded_at > (select max(...) from this)` would scan all of raw every hour.

### `fct_station_availability_hour`: rollup
**Grain:** station × UTC hour, carrying the New York wall-clock hour and service date.
- It is keyed on UTC, because the local hour 1:00–2:00 happens twice on the November DST change.
- It is partitioned by New York **service date** and rebuilt for the last 3 days with `insert_overwrite` on static partitions (D18). Static partitions mean no destination scan and an exact replacement.

### `fct_trips`: transaction fact
**Grain:** one row per `ride_id`, deduplicated with the latest load winning.
- **Timestamps:** both New York wall-clock and UTC are kept. Demand profiles use local time; joins to GBFS use UTC.
- **Bad rows:** they are flagged, not filtered: `is_valid_duration` (60 s to 24 h) and `has_start_station` / `has_end_station`. Facts keep everything; marts choose.
- **Incremental:** a merge on `ride_id`, limited to destination rows at or after the earliest `started_at` in the new batch. Trips change monthly, so the daily run is nearly free.

### `fct_station_hour_trips`: aggregated demand fact
**Grain:** station `short_name` × UTC hour. Departures are bucketed by start time and arrivals by end time.
- **Why `short_name` and not `station_id`?** Trip files carry `short_name`. Mapping happens at the mart, through `dim_station_current`, at a 99.67% trip match (D20). Keeping the fact on the source key avoids baking a mapping into history.

### `fct_rebalancing_events`: inferred visit fact
**Grain:** one inferred truck or valet visit to a station. A visit is a run of same-direction qualifying jumps, each within 10 minutes of the previous one, so a truck unloading 6 + 6 + 6 bikes over three reports counts once (`jump_count = 3`).
- **Detection:** a rider moves a station's count by one. A jump of ≥5 bikes between consecutive distinct reports ≤3 minutes apart, while the station is fully in service, and not explained by bikes or docks going to or from disabled, is a truck or a valet (D22).
- **False positives:** group rides, and a busy station's report arriving late, which makes several rides look like one jump.
- **False negatives:** small top-ups (under 5 bikes), and a swap that removes and adds in one interval.
- **Tuning:** the thresholds are vars, so sensitivity can be tested.
- **Effect:** empty and full minutes in the 60 minutes before vs after. This is a before/after comparison, not a causal estimate: trucks go where stations are already empty, so "after" regresses toward normal on its own. A fair evaluation would compare against similar empty episodes without a visit.

## Dimensions

### `dim_station`: SCD type 2
**Grain:** one row per station version: (station_id, valid_from).
- **Tracked attributes:** name, short_name, lat/lon (rounded to 5 dp, about 1 m, so GPS jitter isn't a "move"), capacity, region and charging. Removals are hard deletes, invalidated.
- **Snapshot vs rebuild (D23):** the dbt snapshot is the system of record going forward, but it only knows history from its first run. `int_station_history_rebuilt` derives the same SCD2 from every hourly `station_information` poll with gaps and islands, which proves the history is reproducible from raw and lets you diff the two.
- **Current row:** `valid_to = 9999-12-31 23:59:59`, so point-in-time joins are `ts >= valid_from and ts < valid_to`, with no NULL handling.
- **`dim_station_current`:** one row per live station, for marts and the dashboard.
- **Borough:** a point-in-polygon test against Census county boundaries (D21).

#### Known issue: a moved station's history is split across ids (noticed 2026-12-27, not fixed)
Citi Bike moves stations for road work and construction, and a move ends one `station_id` and starts another. A station can also change id without moving. Nothing in the feed links the old id to the new one, so the models treat them as separate stations. A look back over a year of trips found about 47 likely moves, and moved stations get no demand history in the rankings ([`station_moves.md`](station_moves.md)). The two seen in the live data, both listed as relocations on [Citi Bike's service page](https://citibikenyc.com/service):

| Station | `station_id` | `short_name` | In the feed (New York time) |
|---|---|---|---|
| Washington Pl & Greene St | `1934749166596673908` | 5755.15 | until Dec 23, 10:36 am |
| Washington Square E, temporary id | `1849472937682331830` | 5755.09_Pillar | Dec 19 to 21 with no bikes, then Dec 23, 10:38 am to Dec 25, 8:46 am |
| Washington Square E, current id | `66db67d2-0aca-11e7-82f6-3863bb44ef7c` | 5755.09 | from Dec 25, 8:23 am |
| DeKalb Ave & S Portland Ave | `1861271680294357158` | 4546.06 | until Dec 26, 11:31 am, with no bikes since live data began |
| S Oxford St & DeKalb Ave | `2299172991276622558` | 4546.09 | from Dec 21, 6:54 pm |

- **Effect on one station's history:** a query on one id, or on `dim_station_current`, starts at the latest id. `mart_rebalancing_need` counts 3 observed days for Washington Square E.
- **Handover:** on Dec 25 both Washington Square E ids were live for 24 minutes while the bikes were moved from one to the other in the feed. `fct_rebalancing_events` has a false drop-off of 26 bikes at 8:32 am from this. For a joined history, take the current id from 8:32 am and drop the temporary id from then on.
- **Test:** the `relationships` test from `fct_station_availability_minute` to `dim_station_current` warns for about three days after an id leaves. That is expected. A sudden jump in the count is not.
- **Why it can wait:** nothing is lost. Raw keeps every poll with its original id, name and position, so the history can be joined later for any past date.
- **Possible fix:** a seed that maps old ids to new ones with the handover time, kept by hand from the service page. A moved station is a different place, so the seed should tell a move from a change of id only.

### `dim_date`, `dim_time_of_day`, `dim_weather_hour`
- **`dim_date`:** one row per date, with ISO day of week, US federal holidays (seed) and `is_workday`. Rush-hour marts use workdays only.
- **`dim_time_of_day`:** one row per minute of the day, with 5- and 15-minute slots and day parts (rush windows come from vars).
- **`dim_weather_hour`:** one row per UTC hour, with precipitation and temperature bands and WMO weather labels.

## Marts

| Mart | Grain | Answers |
|---|---|---|
| `mart_station_day_availability` | station × service date | Minutes empty and full, % of in-service time, SLA met |
| `mart_system_availability_5min` | 5-minute slot | How many stations are empty or full right now, as a curve |
| `mart_rush_hour_stockouts` | station × workday × am/pm | Which stations fail commuters, and what it costs in trips |
| `mart_demand_availability_gap` | station × day of week × hour | Expected demand vs observed availability, and estimated lost trips |
| `mart_rebalancing_need` | current station | Where trucks should go, and what kind of visit is needed |
| `mart_feed_coverage_hour` | UTC hour | Whether the pipeline was watching (Railway vs PC backup) |

### Lost-demand model (D19)
The live feed starts 2026-12-16, and trip history ends 2026-11-30, so they never overlap. Expected demand for a station-hour of the week is the average over the same-season months of history (Dec–Feb by default). Then:

```
est_lost_departures = expected_departures × (minutes_empty / minutes_in_service)
```

Assumptions, stated so they can be challenged:
1. Demand is spread evenly within the hour.
2. A rider who finds an empty station does not ride from it.
3. Last winter's demand is a fair stand-in for this winter's.

Walk-offs to a neighbouring station make the system-level figure an upper bound. Suppressed demand (riders who have learned not to try) makes the station-level figure a lower bound. The dashboard labels these figures as estimates.

## Semantic layer

MetricFlow semantic models sit on the marts and facts. Metrics include `pct_time_empty`, `availability_sla_rate`, `ebike_share` and `est_lost_departures`. See [`semantic_layer.md`](semantic_layer.md).

## Testing philosophy
- **Every model:** a documented grain and a primary-key test on that grain.
- **Contracts:** enforced on everything the dashboard reads.
- **Cost:** tests on the minute fact use a 3-day window in prod, because otherwise every daily run would scan its full history.
- **Reconciliation:** singular tests reconcile layers (hourly vs minute) and check SCD2 integrity.
