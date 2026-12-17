# Railway deployment

Project `spirited-analysis`, environment `production`. Two services, configured through the Railway API (service settings), not a `railway.json` file. Config-as-code files are deprecated from 2027-01-01.

| Service | Kind | Source dir uploaded | Dockerfile | Settings |
|---|---|---|---|---|
| `poller` | always-on worker | `poller/` | `Dockerfile` | restart policy ALWAYS, 1 replica |
| `transform` | cron (one-shot) | repo root | `transform/Dockerfile` | cron `7 * * * *`, restart policy NEVER |

Variables (set as service variables, never committed):

| Service | Variable | Meaning |
|---|---|---|
| both | `GCP_SA_JSON` | Service-account key JSON (content) |
| poller | `GCS_BUCKET`, `POLL_OFFSET_S` | Bucket name; second of the minute to poll at (30) |
| transform | `RAILWAY_DOCKERFILE_PATH` | `transform/Dockerfile` |
| transform | `FULL_BUILD_HOUR_UTC` | UTC hour of the daily full build (6) |

Deploy (needs the Railway CLI and a project token in `RAILWAY_TOKEN`):

```bash
deploy/railway_deploy.sh poller      # uploads poller/
deploy/railway_deploy.sh transform   # uploads the repo root, minus .railwayignore
```

Cost guardrail: the whole project must stay under $5 a month of Railway usage. `docs/STATUS.md` records the measured figure.
