# Citi Bike dashboard (Evidence)

Static Evidence.dev site over the BigQuery marts of this repo. Pages: system overview, stations map, rush hour, lost demand, rebalancing, pipeline health.

## Run locally

Needs Node 22, `jq`, and a service-account key with read access to the `marts` dataset.

```bash
cd dashboard
npm ci
export GOOGLE_APPLICATION_CREDENTIALS=~/.config/citibike/gcp-sa.json
source scripts/env_from_key.sh     # exports EVIDENCE_SOURCE__citibike__client_email / __private_key, prints nothing
npm run sources                    # runs sources/citibike/*.sql against BigQuery into .evidence/ (about 0.6 MB)
npm run dev                        # live-reload at http://localhost:3000/citibike-pipeline/
npm run build                      # static site in build/ (about 90 MB, mostly the Evidence runtime)
```

`build/` is served under the base path `/citibike-pipeline` (set in `evidence.config.yaml`). To preview it, serve a folder that contains `citibike-pipeline -> build`, for example `npx serve`.

## Where the queries come from

- `sources/citibike/connection.yaml`: BigQuery project `citibike-pipeline-517921`, location `us-east1`, service-account auth. It holds no credentials.
- `sources/citibike/*.sql`: one query per mart table, selecting only the columns the pages use, with date windows (14 to 60 days) so extracts stay small. The 12M-row `fct_station_hour_trips` is only read as a 168-row aggregate (`demand_history.sql`). `fct_trips` is never read.
- `pages/*.md`: DuckDB SQL over those extracts (`citibike.<name>`), plus charts. Each page ends with "How this is measured", linking the dbt model.

Colors: orange = empty, blue = full, greys otherwise (`evidence.config.yaml`).

## Deploy

`.github/workflows/pages.yml` builds and deploys to GitHub Pages. It is manual (`workflow_dispatch`) and gated on the repo variable `PAGES_ENABLED == 'true'`, because Pages needs a public repo (decision D12). It reads the key JSON from the secret `GCP_SA_JSON`, extracts `client_email` and `private_key` with `jq`, masks them and exports them as the two `EVIDENCE_SOURCE__citibike__*` variables. A daily schedule is commented out in the workflow.
Data is a snapshot taken at build time; the site is only as fresh as the last build.
