"""Exercise the actual scratch container with an enabled shared limiter."""
import concurrent.futures
import json
from urllib.error import HTTPError
from urllib.request import Request, urlopen

BASE = "http://127.0.0.1:18082"

def attempt(i):
    if i % 2:
        req = Request(BASE + "/analyze?device_id=rate-test-unknown")
    else:
        body = b'{"device_id":"rate-test","timestamp":"2026-01-01T00:00:00Z","cpu":45,"rps":1000}'
        req = Request(BASE + "/analyze", body, {"Content-Type": "application/json"}, method="POST")
    try:
        with urlopen(req, timeout=5) as response:
            return response.status
    except HTTPError as exc:
        if exc.code == 429:
            assert exc.headers.get("Retry-After") == "1"
            assert json.load(exc)["error"] == "rate_limited"
        return exc.code

with concurrent.futures.ThreadPoolExecutor(max_workers=16) as pool:
    statuses = list(pool.map(attempt, range(32)))
assert 429 in statuses and any(code in (200, 404) for code in statuses), statuses
assert set(statuses) <= {200, 404, 429}, statuses
for path in ("/healthz", "/readyz", "/metrics"):
    with urlopen(BASE + path, timeout=5) as response:
        assert response.status == 200
        if path == "/metrics":
            assert b'status="429"' in response.read()
print(json.dumps({"passed": True, "accepted": sum(c in (200, 404) for c in statuses), "rejected": statuses.count(429)}))
