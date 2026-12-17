# Decisions log

Dated, append-only. Each entry: the decision, why, and what was rejected.

## 2026-12-16

**D1. Python 3.12 venv managed by uv, at `.venv/`.** The system Python is 3.14, which dbt and Dagster wheels do not fully support yet. uv gives a pinned interpreter without touching system packages. Rejected: system pip (PEP 668 blocks it), conda (heavier, not needed).

**D2. dbt-core 1.12 with dbt-duckdb 1.12, not dbt v2.** dbt v2 is now the default for new installs, but dbt-duckdb, MotherDuck and MetricFlow support for v2 is not confirmed yet, and most job postings still describe dbt Core v1 projects. The models stay plain SQL plus Jinja so a later move to v2 is a config change, not a rewrite. Revisit once the project is live.

**D3. Raw GBFS data lands in warehouse tables through a Python loader, not by pointing dbt at local JSON globs.** A loader reads the gzipped snapshots, flattens them lightly to one row per station per snapshot, and appends to `raw.*` tables with `_source_file` and `_loaded_at`. A ledger of loaded files makes it idempotent. The same loader can write to a local DuckDB file or to MotherDuck by changing the connection string, so dbt sources look the same in both targets. Rejected: `read_json('data/raw/**')` inside dbt sources (works only where the files live, so it breaks on MotherDuck and in CI).

**D4. Trip history window: December 2025 to November 2026 (12 months, NYC only).** That is the most recent full year in the `tripdata` bucket. Jersey City files (`JC-*`) are excluded: GBFS feed `bkn` covers NYC only. Rejected: a few months only (too thin for seasonality); multi-year (slow to load, adds schema-drift work without adding a new skill to show).

**D5. Pinned stack: dbt-core 1.12.8, dbt-duckdb 1.12.0, dbt-metricflow 0.16.0, Dagster 1.13.34 with dagster-dbt 0.29.34, DuckDB 2.0.1** (see `requirements.txt`). These were installed together in a clean venv and each CLI ran. dbt-core 2.x is not on PyPI as a stable release yet, which settles D2 for now. Evidence.dev has a DuckDB connector (`@evidence-dev/duckdb` 2.0.1), so the dashboard can read the same warehouse file.

**D6. Keep the GBFS raw tables close to the feed.** 0/1 flags stay integers in `raw.station_status`; staging casts them to booleans. Scooter counts (`num_scooters_*`) are dropped at load because Citi Bike has no scooters in NYC and they are always present only as zeros or nulls. Rejected: typing and renaming in the loader (it hides what the source sent and moves logic out of dbt, where it is tested).

## 2026-12-16 (phase 2: production stack)

**D7. Warehouse: BigQuery (project `citibike-pipeline-517921`, datasets in `us-east1`).** BigQuery serves prod and CI. Each CI run gets its own dataset, which is dropped afterwards. Local DuckDB stays for fast unit tests and offline dev only. The owner's day job ran on BigQuery, and the free tier (10 GiB storage, 1 TiB queries a month) covers this project. Rejected: MotherDuck (dropped, and its target removed), Snowflake (30-day trial only, rejected outright, with no port or target).

**D8. Ingest runs on Railway as two services, within $5 a month in Railway usage.** The `poller` is an always-on Python worker. It polls every 60 s, aligned to the minute, and writes gzipped JSON to GCS. The `transform` service is an hourly Railway cron: a one-shot container runs the Dagster job (load → `dbt build` → checks) and exits. The poller must be a worker because Railway cron can't run more often than every 5 minutes. The poller uses no pandas, to keep memory near 60 MB. Rejected: a long-running Dagster daemon and webserver (about 300 MB of RAM, around the clock, which would blow the budget); Cloud Run or Cloud Functions (outside the agreed stack).

**D9. GCS is the raw landing zone: `gs://citibike-raw-landing-dump/raw/gbfs/<feed>/dt=YYYY-MM-DD/<feed>_<UTC ts>.json.gz`.** Files are the feed's bytes, unchanged and gzipped. GCS is the system of record, and BigQuery `raw.*` is a reloadable copy. BigQuery batch loads are free. Rejected: streaming inserts (cost money, and leave a streaming buffer that DML can't touch); external tables over GCS (every query rescans the JSON).

**D10. The PC collector keeps running as a backup feed until Railway has 7 clean days.** Its files, from 2026-12-16 21:07 UTC on, are backfilled into the same GCS layout. The two feeds overlap, so `dbt` dedupes on `(station_id, last_reported)`. Rejected: stopping the PC timer at cutover (station history can't be backfilled, so a backup feed is worth more than the small duplication).

**D11. Poll interval stays 60 s.** Marts report on a 5-minute grid where that reads better, and minute grain is kept underneath.

**D12. Dashboard: Evidence.dev on GitHub Pages**, built by GitHub Actions from the marts and the semantic layer. The deploy workflow is in the repo but stays off until the repo is public, because Pages needs a public repo. Rejected: Tableau Public (a second tool, and not code-reviewable).

**D13. The repo goes public once the README, `docs/DESIGN.md` and the dashboard are ready.** The owner flips visibility, never the build agent. A secrets, absolute-paths and personal-data sweep comes first.

**D14. BigQuery datasets use physical (compressed) storage billing, with 48 h of time travel.** Station status changes almost every poll: on the first day, 123k of 176k rows had a new `last_reported`. So de-duplicating at load would save little, and raw is about 1 GB a day in logical bytes. Columnar compression of these repetitive rows is large, so physical billing is the cheap way to keep everything. Rejected: dropping columns from raw (D6: raw stays faithful); expiring raw partitions now (revisit if storage passes the free tier, since GCS can reload them).

**D15. The hourly run builds only the incremental availability path; the full build and every test run daily.** BigQuery bills at least 10 MB per table referenced in each query, and that includes tests. About 150 models and tests an hour, 720 times a month, would use most of the 1 TiB free query tier on minimums alone. So the hourly selector is `tag:hourly` (raw → staging → availability fact → its key tests), and the 06:00 UTC run is a full `dbt build`. Tests on large facts take a `where` window in prod. Rejected: a full build every hour (roughly 1 TB a month); dropping tests (they are the point of the project).

**D16. Non-prod dbt targets write every model to one dataset (`target.schema`).** CI then drops a single dataset per run. Prod uses `staging`, `intermediate`, `marts` and `snapshots` datasets. Rejected: prefixed datasets per layer per PR (four datasets to clean up per run).

**D17. `fct_station_availability_minute` is insert-only, with a literal `_loaded_at` watermark.** A minute that is already in the table is never replaced. Within one batch, the latest poll in each minute wins. The PC backup polls at :05 and Railway at :30, and at minute grain those are equivalent observations. The run resolves the watermark (`max(loaded_at)`) and the batch's first minute to literals before the query, so BigQuery prunes raw partitions, `_loaded_at` clusters and the target partition used in the anti-join. The MERGE has no key (`ON FALSE`), so it is a pure insert with no destination rewrite. Data older than `merge_window_days` needs `--vars '{backfill_from: …}'`. Rejected: a MERGE on (station_id, minute) with update, which rewrites whole day partitions every hour (about 300+ GB a month); insert_overwrite of today's partition (it needs a full day of raw each run); a watermark subquery inline (it defeats pruning, so every hourly run would scan all of raw); a QUALIFY dedupe in the staging view (it blocks predicate pushdown).

**D18. Daily-grain models use `insert_overwrite` with static partitions.** These are `fct_station_availability_hour`, `mart_station_day_availability`, `mart_system_availability_5min` and `fct_rebalancing_events`. Each run replaces the last `merge_window_days` New York dates plus today, with the dates computed in Jinja. Static partitions cost no destination scan and replace exactly those days. Partitions are New York service dates, so a day means a rider's day. Rejected: UTC dates (a 7 pm rush would be split across two days).

**D19. Demand for the live period comes from same-season trip history.** Trip history ends 2026-11-30 and live availability starts 2026-12-16, so the two never overlap. Expected demand per station and hour of week is the average over the baseline months (`demand_baseline_months`, default Dec–Feb). Estimated lost departures = expected departures × share of the hour the station was empty. This is a model, not a measurement: walk-offs to neighbouring stations make it an upper bound for the system, while suppressed demand (riders who no longer try) makes it a lower bound per station. Rejected: waiting for 2026-12 trip files (published around mid-January, and still no overlap with live data until then); using the GBFS feed alone (it shows emptiness but not the riders it turned away).

**D20. Trip station ids join to GBFS `short_name`.** For 2026-11, 99.4% of distinct start station ids and 99.67% of trips match a current `short_name`. Unmatched and null-station trips are kept and flagged, never dropped.

**D21. Borough comes from Census county polygons, stored as a seed.** These are the five NYC counties from `bigquery-public-data.geo_us_boundaries.counties`, simplified to 30 m, stored as WKT in `seeds/nyc_boroughs.csv`. The public dataset sits in the US multi-region, and a us-east1 job cannot read it. Stations in no polygon (Jersey City and Hoboken: 109 stations) are labelled 'Outside NYC'. Rejected: lat/lon bounding boxes (308 stations unknown and visible errors in Midtown).

**D22. Rebalancing is inferred from jumps between consecutive distinct reports.** An event is a change of at least 5 bikes within 3 minutes while the station is fully in service, excluding changes explained by bikes or docks moving to or from disabled. The effect is measured as empty and full minutes in the hour before and after. This is a heuristic with known false positives (group rides) and false negatives (small top-ups), discussed in `docs/modeling.md`. Rejected: using trips to explain changes (no trip data for the live period).

**D23. The station SCD2 has two builds: a dbt snapshot (system of record) and a deterministic rebuild from raw.** The snapshot (`check` strategy, `hard_deletes: invalidate`) is the standard dbt pattern, but it captures history only from its first run. `int_station_history_rebuilt` derives the same history from every hourly `station_information` poll (gaps and islands), so the history can be proven, rebuilt and compared. `dim_station` reads the snapshot.

**D24. Three jobs, sized to what changes.** The `hourly_job` runs the load, the minute fact and the two ledger checks, with no dbt tests. The `daily_job` (06:00 UTC) builds everything except the trip-history models and runs every dbt test. The `full_job` also rebuilds the `tag:static` trip models; it runs on the 2nd of each month, or by hand after a month of trips is loaded. Measured on the first day:
- A full build processed 5.1 GB, about 95% of it from trip models that change monthly.
- Unique and relationship tests on 3 days of the minute fact would read about 500 MB each, so running them hourly would cost about 700 GB a month.

Projected BigQuery use is about 15 GB a month hourly, about 15–30 GB a month daily and about 5 GB a month for the full job, against the 1 TiB free tier. Rejected: hourly dbt tests on a shorter window (still about 80 MB per test per hour, for little extra safety beyond the ledger checks); rebuilding trips daily.

**D25. Railway services are configured through the API, not `railway.json`.** Railway deprecates config-as-code files on 2027-01-01. Service settings are set with `serviceInstanceUpdate`: the cron schedule, restart policy and Dockerfile path. They are documented in `deploy/railway.md`, and `deploy/railway_deploy.sh` deploys a service. Rejected: migrating to the new `.railway/railway.ts` format now (new, and not needed for two services).

**D26. Rebalancing is counted in visits, not jumps.** The first evening showed one station gaining 6, 6 and 6 bikes in three consecutive reports. That is one truck unloading, not three visits. Same-direction jumps within `rebalance_visit_gap_minutes` (10) are merged into a visit (gaps and islands on the jump sequence), and the after-window starts when the visit ends. Rejected: counting jumps (it inflates events per day and makes "after" overlap the unloading itself).

## 2026-12-16 (extra feeds)

**D27. Only official public endpoints.** The pipeline polls only feeds listed in the official GBFS discovery files: `gbfs.lyft.com/gbfs/2.3/bkn/gbfs.json`, and `gbfs.citibikenyc.com/gbfs/gbfs.json` for 1.1. It never calls the citibikenyc.com map GraphQL endpoint (`account.citibikenyc.com/bikesharefe-gql`) or any other unofficial API. Decided by the owner.

**D28. Record `ebikes_at_stations` (GBFS 1.1) every 5 minutes.** It is the only official source of e-bike battery data. It is empty today (`{"stations": []}`, 83 bytes), so it is recorded anyway, and a warn-level dbt test flags the first poll that carries stations, so its schema can be modelled then. Its raw table keeps the payload as JSON, because no row shape has been published yet. Decided by the owner.

**D29. Record six small GBFS 2.3 feeds hourly, alongside `station_information` and `system_alerts`:** `system_pricing_plans`, `vehicle_types`, `system_regions`, `system_information`, `system_hours` and `system_calendar`. They change rarely, but they can't be backfilled (price changes are SCD material). Skipped: `free_bike_status` (always empty in NYC). Decided by the owner.

**D30. Rejected sources:** MTA subway alerts, e-scooter feeds and Bike Angels. Sources that can be downloaded later are not recorded live: weather and past forecasts, TLC trips, 311, permitted events, DOT bike counters and MTA ridership. They are listed as future joins in `docs/DESIGN.md`. Decided by the owner.

**D31. One poller service with a schedule per feed.** The Railway `poller` holds a feed table with each feed's URL and interval in minutes (1, 5 or 60), and every feed lands at its own `raw/gbfs/<feed>/dt=YYYY-MM-DD/` path. Feed names are unique across GBFS versions, so `ebikes_at_stations` from 1.1 sits beside the 2.3 feeds. The version is kept in the payload and in the raw table. Each feed has its own raw table and source freshness check. The new feeds add about 200 small requests a day, which is negligible for memory and CPU, so the $5 a month limit is unaffected. Rejected: one Railway service per feed (each always-on service costs its own base memory).
