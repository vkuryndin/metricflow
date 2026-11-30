"""Black-box integration tests against two real MetricFlow containers."""
import argparse
import json
from datetime import datetime, timezone
from urllib.error import HTTPError
from urllib.request import Request, urlopen

def call(base, path, method="GET", body=None, expected=200):
    raw = json.dumps(body).encode() if body is not None else None
    req = Request(base+path, raw, {"Content-Type":"application/json"} if raw else {}, method=method)
    try:
        with urlopen(req, timeout=5) as r:
            status, data = r.status, r.read()
    except HTTPError as e:
        status, data = e.code, e.read()
    if status != expected:
        raise AssertionError(f"{method} {path}: expected {expected}, got {status}: {data!r}")
    return data.decode()

def main():
    p=argparse.ArgumentParser()
    p.add_argument("--first", default="http://127.0.0.1:18080")
    p.add_argument("--second", default="http://127.0.0.1:18081")
    args=p.parse_args(); urls=[args.first,args.second]
    checks=[]
    for u in urls:
        assert json.loads(call(u,"/healthz"))["status"]=="ok"
        assert json.loads(call(u,"/readyz"))["status"]=="ready"
    checks.append("health and readiness on both replicas")
    for i in range(51):
        event={"device_id":"smoke-shared","timestamp":datetime.now(timezone.utc).isoformat(),"cpu":90 if i==50 else 44+i%3,"rps":1000}
        data=json.loads(call(urls[i%2],"/analyze","POST",event))
        assert data["sequence"]==i+1
        assert data["ready"]==(i==50)
        assert data["anomaly"]==(i==50)
    checks.append("51 writes across both replicas, exact shared sequence, warmup, anomaly")
    for u in urls:
        result=json.loads(call(u,"/analyze?device_id=smoke-shared"))
        assert result==data
        call(u,"/analyze?device_id=unknown-smoke-device",expected=404)
        call(u,"/analyze?device_id=bad%20id",expected=400)
        call(u,"/analyze","DELETE",expected=405)
        call(u,"/analyze","POST",{"device_id":"a"},expected=400)
        metrics=call(u,"/metrics")
        assert "metricflow_events_processed_total" in metrics
        assert "metricflow_cache_lookups_total" in metrics
        assert "metricflow_redis_operations_total" in metrics
        assert "go_goroutines" in metrics
        call(u,"/debug/pprof/",expected=404)
    checks.append("shared reads, validation, 404/405, metrics, pprof not public")
    print(json.dumps({"passed":True,"checks":checks,"last_result":data},indent=2))
if __name__=="__main__":main()
