# Citi Bike availability pipeline

**Where and when do Citi Bike stations fail riders, and how many trips does that cost?**

This is a live analytics engineering project. It collects the station status of all ~2,500 New York Citi Bike stations every minute, models it in dbt on BigQuery with 46 million historical trips, and publishes a dashboard on where stations run empty or full, what that costs in lost trips, and where rebalancing trucks should go.

- **Dashboard:** Evidence.dev, built from the dbt marts. Live at [pratijayguha.github.io/citibike-pipeline](https://pratijayguha.github.io/citibike-pipeline), rebuilt daily (screenshots in [`docs/img/`](docs/img/)).
- **Stack:** Python poller on Railway → GCS → BigQuery → dbt (staging, SCD2 snapshot, facts, dims, marts, MetricFlow) → Dagster → Evidence. CI runs on GitHub Actions.
- **Docs:** [design](docs/DESIGN.md) · [modeling notes](docs/modeling.md) · [semantic layer](docs/semantic_layer.md) · [decision log](docs/decisions.md) · [status](docs/STATUS.md)

![Dashboard home: share of stations empty or full every 5 minutes, worst stations](docs/img/dashboard_index.png)

## The problem

A bike-share station fails a rider in two ways: it has no bike to take, or no free dock to return one. Both happen in predictable places at predictable times. Residential stations drain in the morning commute and office districts fill up, and the evening reverses it. The operator rebalances with trucks, so the questions are:

1. Which stations are empty or full, when, and for how long?
2. How many trips does that cost?
3. Where should trucks go, and do their visits help?

The public GBFS feed shows each station's bikes and docks right now, but it keeps no history. Every minute not collected is lost, so the pipeline polls every 60 seconds and keeps everything.

## Architecture

```mermaid
flowchart LR
    G[GBFS feed] -->|every 60 s| P[Railway poller]
    G -->|backup, every 60 s| PC[PC collector]
    P --> GCS[(GCS raw landing)]
    PC -->|sync| GCS
    S3[Trip history<br/>46M rides] --> RAW
    GCS -->|hourly Dagster job:<br/>batch load + ledger| RAW[(BigQuery raw)]
    RAW --> DBT[dbt: staging → snapshot →<br/>facts and dims → marts → MetricFlow]
    DBT --> E[Evidence dashboard]
```

- **Ingest:** an always-on Python worker on Railway polls `station_status` every minute, plus `station_information` and `system_alerts` hourly. It writes the feed's bytes, gzipped, to GCS. A collector on a PC polls too, as a backup feed. Both land in the same layout, and dbt deduplicates them.
- **Load:** every hour, a one-shot Railway cron container runs a Dagster job. The job batch-loads new GCS files into BigQuery `raw` (free load jobs, with an idempotent ledger), then runs `dbt build`.
- **Transform:** dbt-core on BigQuery. Hourly runs build only the incremental minute fact and the two live marts. A daily run builds everything and runs every test (decision D15, to stay inside the free query tier).
- **Serve:** Evidence.dev pages are written in SQL and Markdown on top of the marts.
- **CI:** every PR runs pytest, sqlfluff and a full `dbt build` in a throwaway BigQuery dataset that is dropped afterwards.

## Data model

| Layer | Models | Grain |
|---|---|---|
| Staging | `stg_gbfs__station_status`, `stg_gbfs__station_information`, `stg_citibike__trips`, `stg_weather__hourly`, … | One source each, typed and renamed |
| Snapshot | `snap_gbfs__stations` | Station SCD type 2 (check strategy, hard deletes invalidated) |
| Facts | `fct_station_availability_minute` | Station × minute (periodic snapshot, incremental) |
| | `fct_station_availability_hour` | Station × hour |
| | `fct_trips` | Ride (transaction fact, 46M rows) |
| | `fct_station_hour_trips` | Station × hour of departures and arrivals |
| | `fct_rebalancing_events` | Inferred truck visit |
| Dimensions | `dim_station` (SCD2), `dim_station_current`, `dim_date`, `dim_time_of_day`, `dim_weather_hour` | |
| Marts | `mart_station_day_availability` | Station × day: minutes empty or full, SLA |
| | `mart_rush_hour_stockouts` | Station × workday × AM/PM rush |
| | `mart_demand_availability_gap` | Station × hour of week: expected demand vs availability |
| | `mart_rebalancing_need` | Station: riders affected per week, recommended action |
| | `mart_system_availability_5min`, `mart_feed_coverage_hour` | System curve; pipeline coverage |

Modeling choices worth a look:

- **An insert-only minute fact with a load-time watermark.** Late files from the backup feed are still picked up, and the watermark is resolved to a literal so BigQuery prunes partitions and clusters (D17).
- **An SCD2 station dimension, built two ways.** The dbt snapshot is the system of record. A deterministic gaps-and-islands rebuild from raw proves the history can be reproduced (D23).
- **Lost demand.** Live availability and trip history never overlap in time, so expected demand comes from same-season history and is priced against observed empty minutes. The assumptions are stated in [modeling notes](docs/modeling.md#lost-demand-model-d19).
- **Contracts and tests.** Contracts are enforced on every mart. Large-fact tests run on a 3-day window, rollups are reconciled against the minute fact in singular tests, and source freshness plus Dagster asset checks watch the feed.

## Metrics

All shares use in-service minutes as the denominator: a closed station isn't failing anyone.

| Metric | Definition |
|---|---|
| % time empty / full | Minutes with 0 bikes (0 free docks) ÷ in-service minutes |
| Availability SLA | A station-day meets it when empty + full minutes are under 5% of in-service minutes |
| Est. lost departures | Expected departures (same-season history) × share of the hour empty |
| Est. blocked arrivals | Expected arrivals × share of the hour full |
| Net flow | Arrivals − departures per station-hour |
| Implied rebalancing event | A jump of ≥5 bikes between consecutive reports ≤3 minutes apart |
| E-bike share | E-bike trips ÷ trips |

The metrics are defined once in the MetricFlow semantic layer (`dbt/models/semantic/`).

## Findings so far

Trip history, Dec 2025 – Nov 2026 (46.05M rides):
- **E-bikes carry 72.8% of rides.** The share is steady at 72–74% every month, so it is not a summer effect.
- **Casual riders range from 9% of rides in Jan–Feb to 21.5% in August.** Members carry the winter.
- **Weekday morning flows are lopsided.** In the 7–10 am rush, `9 Ave & W 33 St` (by Penn Station and Hudson Yards) gains about 103 bikes a weekday more than leave it. `W 43 St & 10 Ave` loses about 56. These are the stations where trucks have to work against the flow.
- **Median ride: 9.0 minutes.**

Live availability, first hours (from 2026-12-16 21:07 UTC; this section grows as data accumulates):
- In the first evening, the average station was empty 9.4% of its in-service time, and 71% of station-days met the 95% availability SLA.
- **Bronx stations were empty 17% of the time**, nearly double Manhattan's 5%. Queens and Brooklyn stations were full 7–9% of the time.

## Costs

The target is under $5 a month in Railway usage, and inside the GCP free tier.

| Item | Estimate |
|---|---|
| Railway poller | ~50 MB RAM, always on: about $0.53 a month (measured) |
| Railway transform | about 1 minute an hour: about $0.20 a month (measured) |
| BigQuery queries | About 115–130 GB a month (hourly, daily and monthly full builds), well under the 1 TiB free tier |
| BigQuery storage | Physical (compressed) billing. Trips are 9.2 GB logical; GBFS raw grows about 1 GB a day logical, much less once compressed. |
| GCS | About 120 MB a day of gzipped JSON |

`docs/STATUS.md` carries the measured figures.

## Run it locally

```bash
uv venv --python 3.12 .venv && uv pip install -r requirements.txt
export GOOGLE_APPLICATION_CREDENTIALS=/path/to/service-account.json
cd dbt && DBT_PROFILES_DIR=. dbt build                     # dev dataset
cd .. && python orchestration/dagster/run_once.py --job hourly
```

You can also run the pipeline offline: `ingest/load_gbfs.py` loads local snapshots into DuckDB, and the `local` dbt target reads it.

## Repository layout

```
poller/                 Railway worker: GBFS → GCS
collector/              PC backup collector (systemd timer)
ingest/                 GCS → BigQuery loader, trips/weather loaders, PC → GCS sync
dbt/                    dbt project (models, snapshots, seeds, tests, semantic layer)
orchestration/dagster/  Dagster assets and the one-shot hourly/daily runner
transform/              Railway cron image for the Dagster job
dashboard/              Evidence.dev dashboard
docs/                   design, modeling notes, decisions, status
```

## Licence

The code is under the [MIT License](LICENSE). It does not cover the data: Citi Bike trip and station data stay under Citi Bike's [data-sharing policy](https://citibikenyc.com/data-sharing-policy). This project is not affiliated with Citi Bike or Lyft.

<!-- owner: edit this section in your own words -->
## How this was built

I built this with AI coding agents (Claude Code) working from my plans. I set the question, the scope and the decisions recorded in [`docs/decisions.md`](docs/decisions.md). The agents wrote most of the code and the first drafts of the docs. The dashboard's numbers regenerate from the code: `dbt build` rebuilds every table behind them, and the `pages` workflow redraws the site from those tables every day.
