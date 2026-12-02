#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
# Pin Redis and monitoring to the current manager's local disk.
node=$(docker info --format '{{.Swarm.NodeID}}')
[[ $(docker info --format '{{.Swarm.ControlAvailable}}') == true ]] || { echo 'Run on the manager.' >&2; exit 1; }
# Avoid silently moving Redis data to another node if the manager changes.
for id in $(docker node ls -q); do
  label=$(docker node inspect -f '{{index .Spec.Labels "metricflow.redis"}}' "$id")
  if [[ $label == true && $id != "$node" ]]; then
    echo 'Redis is pinned to another node. Do not move it without migrating data.' >&2; exit 1
  fi
done
docker stack config -c stack.yaml >/dev/null
bash scripts/init-secrets.sh
docker node update --label-add metricflow.redis=true "$node" >/dev/null
docker stack deploy -c stack.yaml --resolve-image always metricflow
docker stack services metricflow
