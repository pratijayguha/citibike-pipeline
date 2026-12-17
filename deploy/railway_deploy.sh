#!/usr/bin/env bash
# Deploy one Railway service. Usage: deploy/railway_deploy.sh poller|transform
# Reads the project token from $RAILWAY_TOKEN or ~/.config/citibike/railway-token (never printed).
set -euo pipefail
svc="${1:?usage: $0 poller|transform}"
root="$(cd "$(dirname "$0")/.." && pwd)"
if [ -z "${RAILWAY_TOKEN:-}" ]; then
  RAILWAY_TOKEN="$(cat "$HOME/.config/citibike/railway-token")"
  export RAILWAY_TOKEN
fi
case "$svc" in
  poller) cd "$root/poller" ;;
  transform) cd "$root" ;;
  *) echo "unknown service: $svc" >&2; exit 2 ;;
esac
railway up --service "$svc" --detach --ci
