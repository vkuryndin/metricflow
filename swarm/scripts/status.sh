#!/usr/bin/env bash
set -euo pipefail
docker node ls
docker stack services metricflow
docker stack ps --no-trunc metricflow
