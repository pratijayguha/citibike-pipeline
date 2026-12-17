#!/usr/bin/env bash
# Source this file (do not execute it) before `npm run sources`:
#   export GOOGLE_APPLICATION_CREDENTIALS=~/.config/citibike/gcp-sa.json
#   source scripts/env_from_key.sh
# Reads the service-account key and exports the Evidence BigQuery source options as
# environment variables. Nothing is printed and no credentials file is written.
if [ -z "${GOOGLE_APPLICATION_CREDENTIALS:-}" ] || [ ! -r "$GOOGLE_APPLICATION_CREDENTIALS" ]; then
  echo "env_from_key.sh: set GOOGLE_APPLICATION_CREDENTIALS to a readable service-account key file" >&2
  return 1 2>/dev/null || exit 1
fi
EVIDENCE_SOURCE__citibike__client_email="$(jq -r '.client_email' "$GOOGLE_APPLICATION_CREDENTIALS")"
# Newlines are escaped as \n; the connector converts them back.
EVIDENCE_SOURCE__citibike__private_key="$(jq -r '.private_key | gsub("\n"; "\\n")' "$GOOGLE_APPLICATION_CREDENTIALS")"
export EVIDENCE_SOURCE__citibike__client_email EVIDENCE_SOURCE__citibike__private_key
