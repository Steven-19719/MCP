#!/usr/bin/env bash
# Creates the "kafka-health-watch" Hermes cron job from kafka-health-watch.prompt.md.
# Usage: ./create-job.sh [--paused]   (pass --paused to create it without scheduling runs)
set -euo pipefail

cd "$(dirname "$0")"

NAME="kafka-health-watch"
SCHEDULE="every 5m"
DELIVER="${DELIVER:-discord}"   # or e.g. DELIVER="discord:#kafka-alerts" ./create-job.sh

hermes cron create "$SCHEDULE" "$(cat kafka-health-watch.prompt.md)" \
  --name "$NAME" \
  --skill kafka-admin \
  --deliver "$DELIVER" \
  "$@"

hermes cron list
