#!/usr/bin/env bash
# Snapshot Citi Bike GBFS feeds. station_status every run (1 min); station_information and system_alerts hourly.
set -euo pipefail
B=https://gbfs.lyft.com/gbfs/2.3/bkn/en
D="$(dirname "$0")/../data/raw/$(date -u +%Y-%m-%d)"; mkdir -p "$D"
T=$(date -u +%Y%m%dT%H%M%SZ)
curl -sSf --max-time 30 -A "citibike-pipeline (personal portfolio)" "$B/station_status.json" | gzip -9 > "$D/station_status_$T.json.gz"
if [ "$(date -u +%M)" = "00" ] || [ ! -f "$D/station_information.done" ]; then
  curl -sSf --max-time 30 "$B/station_information.json" | gzip -9 > "$D/station_information_$T.json.gz"
  curl -sSf --max-time 30 "$B/system_alerts.json" | gzip -9 > "$D/system_alerts_$T.json.gz" || true
  touch "$D/station_information.done"
fi
