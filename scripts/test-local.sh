#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
[[ -f config.json ]] || { echo 'Create config.json from config.example.json first.' >&2; exit 1; }
mkdir -p reports bin
go mod tidy
go mod verify
[[ -z "$(gofmt -l cmd internal)" ]] || { gofmt -l cmd internal; exit 1; }
go vet ./...
go test -count=1 -json -coverprofile=reports/coverage.out ./... | tee reports/tests.jsonl
go tool cover -func=reports/coverage.out | tee reports/coverage.txt
go tool cover -html=reports/coverage.out -o reports/coverage.html
go run ./cmd/verify-analytics | tee reports/analytics.json
go test ./internal/analytics -run '^$' -fuzz '^FuzzDecode$' -fuzztime 5s -parallel 2 | tee reports/fuzz.txt
CGO_ENABLED=1 go test -race -count=1 ./... | tee reports/race.txt
if command -v python3 >/dev/null; then python3 scripts/test-to-junit.py reports/tests.jsonl reports/junit.xml; fi
go build -buildvcs=false -trimpath -ldflags "-X main.version=$(cat VERSION)" -o bin/metricflow ./cmd/metricflow
go build -buildvcs=false -trimpath -o bin/loadtest ./cmd/loadtest
