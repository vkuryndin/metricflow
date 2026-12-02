#!/usr/bin/env bash
set -euo pipefail
# Run on the Swarm manager as root. No secrets are written to disk or Git.
if [[ $(docker info --format '{{.Swarm.ControlAvailable}}') != true ]]; then
  echo 'Run on the Swarm manager.' >&2; exit 1
fi
names=(metricflow_redis_config_v1 metricflow_app_config_v1 metricflow_exporter_config_v1)
count=0
for name in "${names[@]}"; do
  if docker secret inspect "$name" >/dev/null 2>&1; then count=$((count+1)); fi
done
if [[ $count == 3 ]]; then echo 'MetricFlow secrets already exist.'; exit 0; fi
if [[ $count != 0 ]]; then
  echo 'Incomplete secret set. Inspect existing secrets before proceeding.' >&2; exit 1
fi
python3 - <<'PY'
import json
import secrets
import subprocess
password = secrets.token_hex(32)
redis_conf = f'''bind 0.0.0.0
protected-mode yes
port 6379
dir /data
appendonly yes
appendfsync everysec
save ""
maxmemory 256mb
maxmemory-policy volatile-lru
requirepass {password}
'''
app_conf = {
    'http_addr': ':8080', 'pprof_addr': '', 'request_timeout': '3s',
    'redis': {'addr': 'redis:6379', 'password': password, 'db': 0,
              'prefix': 'metricflow:v1:', 'pool_size': 32, 'timeout': '500ms'},
    'processing': {'workers': 16, 'queue_size': 2048, 'cas_retries': 32},
    'cache': {'enabled': True, 'ttl': '60s'},
    'rate_limit': {'enabled': False, 'rps': 1000, 'burst': 5000},
}
items = {
    'metricflow_redis_config_v1': redis_conf,
    'metricflow_app_config_v1': json.dumps(app_conf),
    'metricflow_exporter_config_v1': json.dumps({'redis://redis:6379': password}),
}
created = []
try:
    for name, content in items.items():
        subprocess.run(['docker', 'secret', 'create', name, '-'], input=content,
                       text=True, check=True, stdout=subprocess.DEVNULL)
        created.append(name)
except Exception:
    for name in reversed(created):
        subprocess.run(['docker', 'secret', 'rm', name], check=False)
    raise
print('MetricFlow secrets created.')
PY
