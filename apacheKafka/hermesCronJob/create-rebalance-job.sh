#!/usr/bin/env bash
# Creates the "kafka-auto-rebalance" Hermes cron job from kafka-auto-rebalance.prompt.md.
# Usage: ./create-rebalance-job.sh [--paused]   (pass --paused to create it without scheduling runs)
set -euo pipefail

cd "$(dirname "$0")"

NAME="kafka-auto-rebalance"
SCHEDULE="every 15m"   # runs inside the 30-min server cooldown stay [SILENT]
DELIVER="${DELIVER:-discord}"   # or e.g. DELIVER="discord:#kafka-alerts" ./create-rebalance-job.sh

hermes cron create "$SCHEDULE" "$(cat kafka-auto-rebalance.prompt.md)" \
  --name "$NAME" \
  --skill kafka-rebalance \
  --deliver "$DELIVER" \
  "$@"

hermes cron list
