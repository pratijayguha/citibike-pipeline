# Design: citibike-pipeline

How the pipeline is built and why. Decisions are numbered in [`decisions.md`](decisions.md) (D1–D34). Grain and modeling choices are explained in depth in [`modeling.md`](modeling.md).

## 1. The question

Citi Bike riders regularly find a station with no bikes (they can't start a trip) or no free docks (they can't end one). The pipeline answers four questions:

1. **Where and when do stations fail riders?** Minutes empty and full per station per day, and an availability SLA.
2. **How much demand is lost?** Expected trips, from history, priced against the minutes a station was empty or full.
3. **Where should rebalancing trucks go?** Stations ranked by riders affected, with their rush-hour drain or fill pattern.
4. **Did rebalancing work?** Inferred truck visits and the station's empty time before and after each one.

## 2. Architecture

```mermaid
flowchart LR
    subgraph Sources
        G[GBFS feeds, official only<br/>station_status 60 s<br/>ebikes_at_stations 1.1 every 5 min<br/>8 reference feeds hourly]
        T[Citi Bike monthly trip files<br/>S3 tripdata]
        W[Open-Meteo hourly weather]
    end
    subgraph Railway["Railway (Hobby, under $5 a month)"]
        P[poller<br/>always-on Python worker<br/>~55 MB RAM]
        X[transform<br/>hourly cron, one-shot<br/>Dagster job → dbt build]
    end
    PC[PC backup collector<br/>systemd timer, :05]
    subgraph GCP
        GCS[(GCS raw landing<br/>raw/gbfs/feed/dt=…/*.json.gz)]
        subgraph BQ[BigQuery us-east1]
            RAW[(raw)]
            STG[(staging)]
            SNAP[(snapshots)]
            MARTS[(marts)]
        end
    end
    E[Evidence.dev dashboard<br/>GitHub Pages]
    CI[GitHub Actions CI<br/>dbt build in a throwaway dataset]

    G --> P --> GCS
    G --> PC -->|sync every 15 min| GCS
    T -->|one-off load| RAW
    W -->|load| RAW
    GCS -->|batch load + ledger| X
    X --> RAW --> STG --> SNAP --> MARTS
    STG --> MARTS
    MARTS --> E
    CI -.-> BQ
```

| Component | Where it runs | Why |
|---|---|---|
| Poller | Railway worker | Railway cron can't run more often than every 5 minutes; a worker loop aligned to the minute can (D8). It needs no pandas and no GCS SDK, so it uses about 55 MB. |
| Backup collector | My PC | Station history can't be backfilled. A second feed covers poller outages until Railway has 7 clean days (D10). |
| Raw landing | GCS | The feed's bytes, unchanged. GCS is the system of record, and BigQuery `raw` can be reloaded from it (D9). |
| Load | Dagster asset in the hourly job | Free batch load jobs, idempotent through the ledger `raw._loaded_files` (D3, D9). |
| Transform | dbt on BigQuery, run by Dagster as a one-shot container | No daemon is left running (D8). Hourly runs build the minute fact only, and a daily run builds everything with every test (D15). |
| Dashboard | Evidence.dev, static build on GitHub Pages | SQL and Markdown live in the repo and are reviewed like code (D12). |

## 3. Data contracts per source

### GBFS `station_status` (every 60 s)
- **Shape:** `{last_updated, ttl, version, data: {stations: [...]}}`, about 2,519 stations per poll.
- **Raw table:** `raw.station_status`, one row per station per poll. It is partitioned by `DATE(_snapshot_ts)` and clustered by `_loaded_at, station_id`.
- **Fields relied on:** `station_id` (string, non-null), `num_bikes_available`, `num_ebikes_available`, `num_docks_available`, `num_bikes_disabled`, `num_docks_disabled` (non-negative integers), `is_installed`, `is_renting`, `is_returning` (0/1), and `last_reported` (epoch seconds).
- **Known quirks:** stations that have never reported send `last_reported = 86400`, which staging maps to NULL. `last_reported` advances almost every minute even when the counts are unchanged. 0/1 flags stay integers in raw and become booleans in staging (D6).
- **Freshness:** warn after 15 minutes, error after 2 hours (dbt source freshness on `_snapshot_ts`).

### GBFS `station_information` (hourly)
- **Raw table:** `raw.station_information`, one row per station per hourly poll.
- **Fields relied on:** `station_id`, `name`, `short_name` (the id used in trip files), `lat`, `lon`, `capacity`, `region_id`. Unmapped fields are kept as JSON in `_extra`.
- **Changes over time:** renames, moves and capacity changes feed the SCD2 station dimension (D23).

### GBFS `system_alerts` (hourly)
- Usually empty. It is loaded and staged so alerts can explain outages later.

### GBFS 1.1 `ebikes_at_stations` (every 5 minutes, D28)
- **URL:** `https://gbfs.lyft.com/gbfs/1.1/bkn/en/ebikes_at_stations.json`. It is in the official GBFS 1.1 discovery for NYC.
- **Raw table:** `raw.ebikes_at_stations`, one row per poll. It holds the whole document as a JSON string (`payload`) plus `item_count` (stations listed), `feed_last_updated`, `feed_ttl` and `feed_version`.
- **State today:** it returns `{"stations": []}`. It is recorded anyway, so history exists from the day it fills. The warn-level dbt test `assert_ebikes_feed_still_empty` fires on the first poll that lists stations; that is the signal to write a real staging parse (battery charge per e-bike).

### GBFS 2.3 reference feeds (hourly, D29)
- **Feeds:** `system_information`, `system_hours`, `system_calendar`, `system_regions`, `system_pricing_plans` and `vehicle_types`. `free_bike_status` is skipped: NYC has no free-floating bikes in it.
- **Raw tables:** one per feed, each with the same one-row-per-poll document schema as `ebikes_at_stations`. Each is partitioned by `DATE(_snapshot_ts)` and clustered by `_loaded_at`.
- **Use:** `stg_gbfs__*` views flatten each feed. `dim_pricing_plan` keeps price history as SCD2, so a price change can be lined up with demand. The others are context (regions, vehicle types and their ranges, hours).
- **Freshness:** each raw table has its own dbt source freshness, and the Dagster check `every_feed_fresh` warns when any feed's newest file is older than three intervals plus the 75-minute load lag.

### Sources policy (D27, D30)
- Only official public endpoints. The citibikenyc.com map GraphQL endpoint (`account.citibikenyc.com/bikesharefe-gql`) and every other unofficial API are never used.
- Rejected: MTA subway alerts, e-scooter feeds and Bike Angels.
- Polled sources are only those that cannot be downloaded later. Every source below can be fetched for past dates whenever it is needed, so it is not recorded live.

### Future joins (download later, not recorded)
| Source | What it would add | Join key |
|---|---|---|
| Weather and archived forecasts (Open-Meteo historical and previous-runs APIs) | Forecast vs actual: does forecast rain suppress demand before it falls? (Actuals are already loaded.) | UTC hour |
| NYC TLC trip records (yellow, green, FHV) | Mode substitution when stations are empty | Taxi zone × hour (stations mapped to zones) |
| NYC 311 service requests | Street and station complaints near outages | Location × date |
| NYC permitted events | Event-driven demand spikes and empty or full stations | Location × hour |
| NYC DOT bicycle counters | Total cycling volume, so Citi Bike share can be estimated | Counter location × hour |
| MTA ridership (subway hourly ridership) | First- and last-mile demand near stations | Station complex × hour (nearest stations) |

### Trip history (monthly files)
- **Raw table:** `raw.trips`. It covers Dec 2025–Nov 2026, NYC only (D4): 46.05M rows. It is partitioned by month of `started_at` and clustered by start and end station.
- **Timestamps:** `started_at` and `ended_at` are New York wall-clock DATETIMEs. Staging converts them to UTC TIMESTAMPs.
- **Station ids:** `start_station_id` and `end_station_id` equal GBFS `short_name`, with a 99.67% trip match (D20). Station ids are null for about 0.1–0.3% of trips (dockless e-bike ends). Those trips are kept and flagged.
- **Durations:** about 12.8k trips have negative, sub-60 s or over-24 h durations. They are flagged `is_valid_duration = false` and excluded from demand.
- **Load:** each month partition is replaced atomically (`trips$YYYYMM`, WRITE_TRUNCATE), with ledger `raw._loaded_static`.

### Weather (hourly, Open-Meteo)
- **Raw table:** `raw.weather_hourly`, one row per UTC hour for NYC. Coverage runs from 2025-12-01 to the last fetch.

## 4. Model DAG

```mermaid
flowchart LR
    subgraph raw
        rs[station_status]
        ri[station_information]
        ra[system_alerts]
        rl[_loaded_files]
        rt[trips]
        rw[weather_hourly]
    end
    subgraph staging
        ss[stg_gbfs__station_status]
        si[stg_gbfs__station_information]
        sa[stg_gbfs__system_alerts]
        st[stg_citibike__trips]
        sw[stg_weather__hourly]
    end
    subgraph intermediate
        il[int_station_information_latest]
        ih[int_station_history_rebuilt]
        ic[int_station_status_changes]
        ib[int_station_demand_baseline]
    end
    snap[(snap_gbfs__stations<br/>SCD2 snapshot)]
    subgraph core["marts/core"]
        fm[fct_station_availability_minute]
        fh[fct_station_availability_hour]
        fr[fct_rebalancing_events]
        ft[fct_trips]
        fth[fct_station_hour_trips]
        ds[dim_station / dim_station_current]
        dd[dim_date]
        dt[dim_time_of_day]
        dw[dim_weather_hour]
    end
    subgraph marts
        m1[mart_station_day_availability]
        m2[mart_system_availability_5min]
        m3[mart_rush_hour_stockouts]
        m4[mart_demand_availability_gap]
        m5[mart_rebalancing_need]
        m6[mart_feed_coverage_hour]
    end
    rs --> ss --> fm --> fh --> m1
    fm --> m2
    ss --> ic --> fr
    fm --> fr
    ri --> si --> il --> snap --> ds
    si --> ih
    ra --> sa
    rt --> st --> ft --> fth --> ib
    rw --> sw --> dw
    fh --> m3
    ib --> m3
    fh --> m4
    ib --> m4
    ds --> m4
    m4 --> m5
    fr --> m5
    rl --> m6
    dd --> m3
```

| Layer | Materialization | Rule |
|---|---|---|
| staging | views | One source each; rename and type only. No window functions over raw, so predicates push down (D17). |
| intermediate | ephemeral, views and tables | Reusable logic: latest station info, rebuilt SCD2 history, distinct reports, demand baseline. |
| snapshots | dbt snapshot | Station SCD2 (`check` strategy, `hard_deletes: invalidate`). |
| marts/core | facts and dims | Kimball-style, with a documented grain on every model and contracts enforced. |
| marts | business marts | One question each, built for the dashboard. |

## 5. Metric definitions

All shares use **in-service minutes** as the denominator: minutes when the station is installed and renting. A closed station is closed; it is not failing riders.

| Metric | Definition | Model |
|---|---|---|
| Minutes empty | In-service minutes with `bikes_available = 0` | `mart_station_day_availability` |
| Minutes full | Installed and returning minutes with `docks_available = 0` | same |
| % time empty / full | Minutes empty (full) ÷ minutes in service | same; MetricFlow `pct_time_empty` |
| Availability SLA | A station-day meets it when empty + full minutes are under 5% of in-service minutes (`sla_max_unavailable_share`) | same; `availability_sla_rate` |
| E-bike share of available bikes | Average e-bikes ÷ average bikes available | same |
| E-bike share of trips | E-bike trips ÷ trips | `fct_trips`; `ebike_share` |
| Net flow | Arrivals − departures per station-hour (positive means the station fills) | `fct_station_hour_trips` |
| Expected departures / arrivals | Same-season average trips in one occurrence of that hour of week | `int_station_demand_baseline` (D19) |
| Est. lost departures | Expected departures × share of the hour empty | `mart_demand_availability_gap`, `mart_rush_hour_stockouts` |
| Est. blocked arrivals | Expected arrivals × share of the hour full | same |
| Riders affected per week | Est. lost departures + est. blocked arrivals over the station's 168 hours of the week | `mart_rebalancing_need` |
| Implied rebalancing visit | Jumps of ≥5 bikes between consecutive reports ≤3 min apart while in service, merged when same-direction and ≤10 min apart | `fct_rebalancing_events` (D22, D26) |
| Rebalancing effect | Empty minutes in the hour before vs after a drop-off | same |
| Feed coverage | Minutes per hour with at least one poll, by feed (Railway vs PC backup) | `mart_feed_coverage_hour` |

## 6. Incremental strategy and cost

BigQuery on-demand pricing bills bytes scanned, with a 10 MB minimum per table referenced in each query. The free tier is 1 TiB of queries and 10 GiB of storage a month. These design choices keep the project inside it:

- **Raw is clustered on `_loaded_at`.** Each hourly run reads only the blocks loaded since the last run, about 25 MB (D17).
- **Watermarks are resolved to literals** before the query runs, because BigQuery prunes only on constants.
- **The minute fact is insert-only**, with a keyless MERGE (`ON FALSE`), so there is no partition rewrite.
- **Daily models use `insert_overwrite` on static date partitions**: the last 3 New York days are replaced (D18).
- **Hourly vs daily (D15):** the hourly job runs the load, the minute fact, its tagged tests and the two live marts (D33) (about 2–25 MB per model). The 06:00 UTC daily run builds everything and every test. Large-fact tests use a 3-day `where` window in prod.
- **CI** builds one day of GBFS and one month of trips into a dataset named after the run, then drops it.
- **Physical storage billing** (D14) charges compressed bytes. Station status repeats heavily from minute to minute, so it compresses well.

Railway is billed by memory and CPU time. The poller uses about 55 MB around the clock. The transform runs about 40 s an hour at about 0.4–0.5 GB. `docs/STATUS.md` carries the measured monthly estimate.

## 7. Testing and quality

- **Generic tests:** keys, not-null, accepted values, accepted ranges and relationships on every mart and dim.
- **Singular tests:** SCD2 integrity (valid ranges, at most one current row per station) and rollup reconciliation (hourly minutes equal the minute fact).
- **Contracts:** enforced on core facts, dims and marts.
- **Source freshness:** on the GBFS feeds.
- **Dagster asset checks:** files loaded in the last 2 hours (error); poll coverage in the last hour (warn below 55 of 60 minutes); every feed fresh within three of its intervals plus the load lag (warn).
- **CI on every PR:** pytest, `dbt build` against a throwaway BigQuery dataset, and sqlfluff.

## 8. Phases

| Phase | Scope | Status |
|---|---|---|
| 0. Collect | PC collector, every minute | Done 2026-12-16 (still running as backup) |
| 1. Land | Railway poller → GCS; PC backup sync; raw loader with ledger | Done 2026-12-16 |
| 2. Model | Staging, SCD2 snapshot, facts, dims, marts, semantic layer, tests | Done (first pass) 2026-12-16 |
| 3. Operate | Hourly Railway cron (Dagster → dbt), CI on PRs | Live 2026-12-16 |
| 4. Present | Evidence dashboard, README case study | Built locally; Pages deploy waits for the repo to go public |
| 5. Harden | 7 clean Railway days → retire the PC feed; weather refresh asset; cost review after a month | Next |
