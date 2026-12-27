# Status

Last updated: 2026-12-17 01:20 UTC (phase 2). Everything planned for phase 2 is built and running. The open items are below. Model, test and metric counts re-checked against the code on 2026-12-19.

## Running
- **Railway `poller`** (project `spirited-analysis`, production): always-on worker. It polls GBFS at second :30 of each minute and writes to `gs://citibike-raw-landing-dump/raw/gbfs/<feed>/dt=YYYY-MM-DD/`. Live since 2026-12-16 22:20 UTC, with a file in every minute so far (61 of 61, 22:21–23:21).
  - Since 23:28 UTC it runs a separate schedule per feed (D31): `station_status` every minute, GBFS 1.1 `ebikes_at_stations` every 5 minutes (empty today; D28), and hourly `station_information`, `system_alerts`, `system_information`, `system_hours`, `system_calendar`, `system_regions`, `system_pricing_plans` and `vehicle_types` (D29).
  - Only official GBFS endpoints are used (D27).
- **Railway `transform`**: an hourly cron at :07 runs a one-shot Dagster job (`orchestration/dagster/run_once.py --job auto`). The first scheduled run, at 23:07 UTC, succeeded in 61 s.
  - Every hour, `hourly_job`: load new GCS files → `fct_station_availability_minute` → the live marts `mart_feed_coverage_hour` and `mart_system_availability_5min` (today's partition only) → ledger checks (D33).
  - At 06:00 UTC, `daily_job`: everything except the trip-history models, with every dbt test.
  - At 06:00 UTC on the 2nd of each month, `full_job`: everything, including the trip-history models (D24).
- **PC collector** `citibike-poll.timer` (backup, polls at :05): unchanged. It keeps running until Railway has 7 clean days, which earliest means 2026-12-23 22:20 UTC (D10).
- **PC → GCS sync** `citibike-sync.timer`: every 15 minutes, uploads the last 2 day folders, skipping files already present.
- **CI** (GitHub Actions) on every push and PR: pytest; `dbt build --target ci` into a per-run dataset (one day of GBFS, one month of trips) that is dropped afterwards; sqlfluff. It is green.

## Done
- Decisions D1–D34 are in `docs/decisions.md`. D27–D31 cover the extra feeds.
- **Ingest:**
  - The poller (`poller/`).
  - The PC backup sync (`ingest/sync_pc_to_gcs.py`). The PC backfill from 2026-12-16 21:07 UTC is complete.
  - The GCS → BigQuery raw loader with the ledger `raw._loaded_files` (`ingest/load_gcs_to_bq.py`).
  - Trips, 46.05M rows Dec 2025–Nov 2026 (`ingest/load_static_bq.py`).
  - The weather refresh asset (`ingest/refresh_weather_bq.py`).
  - Seven new raw tables, one row per poll each, for the extra feeds. Each has dbt source freshness, a `stg_gbfs__*` view and the Dagster check `every_feed_fresh`.
  - `dim_pricing_plan` keeps price history. Today it holds one plan: EBIKE_SINGLE_RIDE, $4.99 plus $0.41 a minute.
  - A warn-level test (`assert_ebikes_feed_still_empty`) fires when `ebikes_at_stations` starts listing stations.
  - Future joins (download-later sources) are listed in DESIGN.md §3.
- **dbt on BigQuery:**
  - 35 models, a station SCD2 snapshot, 2 seeds, 210 tests, contracts on the facts, dims and marts, and an exposure for the dashboard.
  - Every target builds: `dev`, `ci` and `prod`.
  - The station SCD2 is built two ways: the snapshot, plus a rebuild from raw.
  - Facts: availability at minute and hour grain, trips, station-hour trips and inferred rebalancing visits.
  - Dimensions: station (with Census-polygon boroughs), date, time of day and weather.
  - Marts: station-day availability and SLA, 5-minute system curve, rush-hour stockouts, demand-versus-availability gap, rebalancing need and feed coverage.
  - The MetricFlow semantic layer: 6 semantic models, 22 metrics and 3 saved queries. `mf validate-configs` passes (`docs/semantic_layer.md`).
- **Dagster:** load → dbt → asset checks, packaged as `transform/Dockerfile`. It ran by hand against prod: the daily job passed 174/174 and the hourly job passed.
- **Evidence dashboard** (`dashboard/`): 6 pages, live at https://pratijayguha.github.io/citibike-pipeline/. It is rebuilt daily at 07:00 UTC by the pages workflow, or by hand with `gh workflow run pages.yml`.
- **Coverage fix (2026-12-17 01:20 UTC).**
  - The cause: the coverage page showed Railway at 13 of 60 minutes because the mart was built partway through 23:00 and not rebuilt until 06:00.
  - The coverage mart is now rebuilt every hour. Hours still in progress are flagged (`is_complete`), and the page shows complete hours only.
  - Railway coverage counts from go-live at 22:21 UTC. The 21:07, 21:17 and 22:19 test files are labelled (D32, D33).
  - Verified after a manual prod `hourly_job` and a pages re-run: the live site shows Railway at 60 of 60 for 23:00 and 00:00 UTC, and 39 of 39 for the go-live hour.
- **Docs:** `README.md` (case study), `docs/DESIGN.md`, `docs/modeling.md`, `docs/semantic_layer.md`, `deploy/railway.md`, and dashboard screenshots in `docs/img/`.

## Cost estimate (measured on the first hour of live usage; re-measure after a full day)
**Railway: about $0.75 a month in total**, under the $4.50 cut line, so no cost cutting is needed. These figures use Railway's rates of $10 per GB-month of memory and $20 per vCPU-month.

| Service | Measured | Projected a month |
|---|---|---|
| `poller` | 3.05 GB-min of memory and 0.096 vCPU-min over 61 minutes, about 0.05 GB on average | ~$0.53 |
| `transform` | about 0.43 GB-min and 0.37 vCPU-min per hourly run, 720 runs a month (daily runs are a little heavier) | ~$0.20 |

**BigQuery queries** are projected at about 115–130 GB a month, against the 1 TiB free tier. About 80 GB of that is the hourly rebuild of the 5-minute mart (D33); the rest is the D24 estimate:

| Run | Processed |
|---|---|
| Hourly | 3 models, under about 0.25 GB per run (D33) |
| Daily | about 0.2–0.5 GB a run, which will grow slowly with the 3-day test windows |
| Full (monthly) | about 5 GB |
| CI | about 1–2 GB per run |

**BigQuery storage** uses physical billing:

| Data | Size |
|---|---|
| Trips | 9.2 GB logical, likely about 1.5 GB physical |
| GBFS raw | about 1 GB a day logical, about 10× smaller compressed |

The physical size can't be measured, because the service account can't read `INFORMATION_SCHEMA.TABLE_STORAGE`. Expect a few cents a month of storage once the 10 GiB free tier is passed. Re-check after a month.

**GCS:** about 120 MB a day of gzipped JSON, a few cents a month. I still have to add the Coldline rule (item 1 below).

## Public release (2026-12-16)

Checklist:
- [x] **Secrets sweep.** There are no keys or tokens in the tree or in git history (`git log -p` grep for private keys, `gho_`/`ghp_` and the Railway token). Credentials live only in `~/.config/citibike/` (mode 600), in Railway service variables and in the GitHub secret `GCP_SA_JSON`. `.gitignore` covers `*.env`, `gcp*.json` and `*-sa.json`.
- [x] **Absolute paths.** None are left in the tree; the collector unit now uses `%h`. An old commit (`8a928d7`) still contains `/home/<user>/…`, which shows only the GitHub username.
- [x] **Internal notes.** My briefs to the coding agents are kept out of the repo, and history was squashed into one commit before release.
- [x] **After going public:** the repo variable `PAGES_ENABLED=true` is set, Pages is enabled (source: GitHub Actions), and the "pages" workflow runs on its daily schedule. The exposure URL in `dbt/models/exposures.yml` points at `https://pratijayguha.github.io/citibike-pipeline/`.
- [ ] **Optional:** re-take the dashboard screenshots after a few days of data. Today's show the first evening only.

## Waiting on me
Each item has a default, which applies until I change it.
1. **GCS lifecycle rule (Coldline after 30 days on `raw/`).** The service account gets a 403 on bucket metadata, so I have to set this myself. In the console: Bucket → Lifecycle → add the rule "Set storage class to Coldline, age 30 days, prefix `raw/`". *Default:* no rule; Standard storage costs a few cents a month.
2. **Basemap on the stations page.** CARTO tiles now need an API key, so the dashboard uses Esri World Light Gray (no key, with attribution). *Default:* keep Esri. The alternative is OpenStreetMap tiles.
3. **Retiring the PC collector.** After 7 clean Railway days (earliest 2026-12-23), the PC timers could be stopped. *Default:* they keep running until I decide to stop them.
4. **2026-12 trip data** is published around mid-January. *Default:* load it by hand with `ingest/load_static_bq.py --months 202612`, then run `run_once.py --job full`. Automating the monthly download is a possible next step.

## Known limitations
- Live data started 2026-12-16, so every live figure covers one evening. The rush-hour and lost-demand pages fill in over the next week.
- "Riders affected per week" sums only the hour-of-week cells observed so far. It is an under-count until a full week is in.
- The rebalancing inference is a heuristic (D22, D26). Its before/after comparison is descriptive, not causal (`docs/modeling.md`).
- `dim_date` and `dim_time_of_day`, and the visit merge in `fct_rebalancing_events`, use BigQuery SQL. The DuckDB `local` target is best-effort for those models.
- When Citi Bike moves a station or changes its id, its history splits across ids, and the switch can create a false rebalancing visit. About 47 stations moved in the past year, and 46 of them rank last in `mart_rebalancing_need` because their demand history is under the old code (`docs/station_moves.md`). Noticed 2026-12-27 and not fixed; raw keeps everything needed to fix it later (`docs/modeling.md`, `dim_station`).
