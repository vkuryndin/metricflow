#!/usr/bin/env bash
# Run only on a Docker-capable Linux host or GitHub runner, after building the image.
set -euo pipefail
cd "$(dirname "$0")/.."
image="${1:-metricflow:local}"
network="metricflow-ci-$$"
redis="metricflow-ci-redis-$$"
a="metricflow-ci-a-$$"
b="metricflow-ci-b-$$"
limited="metricflow-ci-limited-$$"
mkdir -p reports
cleanup(){
  docker logs "$a" > reports/container-a.log 2>&1 || true
  docker logs "$b" > reports/container-b.log 2>&1 || true
  docker logs "$redis" > reports/container-redis.log 2>&1 || true
  docker logs "$limited" > reports/container-limited.log 2>&1 || true
  docker rm -fv "$a" "$b" "$redis" "$limited" >/dev/null 2>&1 || true
  docker network rm "$network" >/dev/null 2>&1 || true
}
trap cleanup EXIT
docker network create "$network" >/dev/null
docker run -d --name "$redis" --network "$network" --network-alias redis redis:8.2-alpine redis-server --protected-mode no --appendonly yes --maxmemory 256mb --maxmemory-policy volatile-lru >/dev/null
for i in {1..30}; do if docker exec "$redis" redis-cli ping | grep -q PONG; then break; fi; sleep 1; done
docker exec "$redis" redis-cli ping | grep -q PONG
for spec in "$a:18080" "$b:18081"; do
  name="${spec%:*}"; port="${spec##*:}"
  docker run -d --name "$name" --network "$network" -p "127.0.0.1:${port}:8080" -e REDIS_ADDR=redis:6379 -e PPROF_ADDR= -e CACHE_TTL=15m "$image" >/dev/null
done
wait_status(){
  local port="$1" expected="$2" status
  for i in {1..40}; do
    status="$(curl -s -o /dev/null -w '%{http_code}' --max-time 4 "http://127.0.0.1:${port}/readyz" || true)"
    if [[ "$status" == "$expected" ]]; then return 0; fi
    sleep 1
  done
  echo "Expected readiness $expected on port $port, got $status" >&2; return 1
}
wait_status 18080 200
wait_status 18081 200
docker exec "$a" /app/metricflow -healthcheck
docker exec "$b" /app/metricflow -healthcheck
python3 scripts/container-smoke.py | tee reports/container-smoke.json
# Test actual dependency outage and recovery; the app containers remain running.
docker stop "$redis" >/dev/null
wait_status 18080 503
wait_status 18081 503
if docker exec "$a" /app/metricflow -healthcheck; then echo "Healthcheck passed during Redis outage" >&2; exit 1; fi
curl -fsS http://127.0.0.1:18080/healthz | grep -q 'ok'
status="$(curl -s -o /dev/null -w '%{http_code}' --max-time 5 -H 'Content-Type: application/json' -d '{"device_id":"outage","timestamp":"2026-01-01T00:00:00Z","cpu":45,"rps":1000}' http://127.0.0.1:18080/analyze)"
[[ "$status" == 503 || "$status" == 504 ]]
docker start "$redis" >/dev/null
wait_status 18080 200
wait_status 18081 200
curl -fsS 'http://127.0.0.1:18081/analyze?device_id=smoke-shared' | python3 -c 'import sys,json; assert json.load(sys.stdin)["sequence"]==51'
printf 'Redis outage: readiness 503; liveness 200; ingestion failed safely; recovery: readiness 200, stored sequence=51.\n' | tee reports/recovery.txt
# Short portable CI smoke-load; the formal >=1000 RPS experiment is on the Ubuntu VM.
go run ./cmd/loadtest -url http://127.0.0.1:18080 -mode post -rps 200 -duration 15s -workers 50 -devices 100 -prefix ci -min-rps 100 -min-success 0.99 | tee reports/container-load.json

# Check the optional per-instance rate limiter on a separate process.
docker run -d --name "$limited" --network "$network" -p 127.0.0.1:18082:8080 -e REDIS_ADDR=redis:6379 -e PPROF_ADDR= -e RATE_LIMIT_ENABLED=true -e RATE_LIMIT_RPS=1 -e RATE_LIMIT_BURST=1 "$image" >/dev/null
wait_status 18082 200
python3 scripts/rate-limit-smoke.py | tee reports/container-rate-limit.json
