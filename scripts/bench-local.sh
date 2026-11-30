#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
[[ -f config.json ]] || { echo 'Create config.json from config.example.json first.' >&2; exit 1; }
mkdir -p reports
go test -run '^$' -bench "${BENCH_FILTER:-.}" -benchmem -benchtime="${BENCH_TIME:-1s}" -count="${BENCH_COUNT:-5}" ./... | tee "reports/bench-$(date +%Y%m%d-%H%M%S).txt"
