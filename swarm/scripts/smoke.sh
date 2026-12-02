#!/usr/bin/env bash
set -euo pipefail
base=${1:-http://127.0.0.1:18080}
base=${base%/}
curl -fsS --max-time 5 "$base/healthz"; echo
curl -fsS --max-time 5 "$base/readyz"; echo
id="swarm-smoke-$(date +%s)-$$"
time=$(date -u +%Y-%m-%dT%H:%M:%SZ)
body=$(printf '{"device_id":"%s","timestamp":"%s","cpu":45,"rps":1000}' "$id" "$time")
curl -fsS --max-time 5 -H 'Content-Type: application/json' -d "$body" "$base/analyze"; echo
curl -fsS --max-time 5 --get --data-urlencode "device_id=$id" "$base/analyze"; echo
curl -fsS --max-time 5 "$base/metrics" | grep '^metricflow_events_processed_total '
