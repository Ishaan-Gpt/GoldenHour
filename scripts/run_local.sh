#!/usr/bin/env bash
# Run all five Golden Hour stages on your machine against any Kafka (local or the Condense cluster).
# Usage: TOPIC_PREFIX=yourteam_ KAFKA_BOOTSTRAP_SERVERS=localhost:9092 scripts/run_local.sh
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p logs
pids=()
for mode in dispatcher verifier detector simulator dashboard; do
  MODE=$mode python3 -u main.py > "logs/$mode.log" 2>&1 &
  pids+=($!)
  echo "started $mode (pid $!)"
done
echo "dashboard: http://localhost:${PORT:-8080}"
trap 'kill "${pids[@]}" 2>/dev/null || true' INT TERM EXIT
wait
