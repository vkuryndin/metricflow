"""Seed device windows for an apples-to-apples GET cache experiment."""
import argparse
import json
from datetime import datetime, timezone
from urllib.request import Request, urlopen
from concurrent.futures import ThreadPoolExecutor

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--url", default="http://localhost:8080")
    p.add_argument("--prefix", default="load")
    p.add_argument("--devices", type=int, default=100)
    p.add_argument("--count", type=int, default=51)
    p.add_argument("--workers", type=int, default=10)
    a = p.parse_args()
    def device(i):
        for n in range(a.count):
            body = json.dumps({"device_id": f"{a.prefix}-{i:04d}", "timestamp": datetime.now(timezone.utc).isoformat(), "cpu": 44+n%3, "rps": 990+10*(n%3)}).encode()
            with urlopen(Request(a.url.rstrip("/")+"/analyze", body, {"Content-Type":"application/json"}), timeout=5) as r:
                if r.status != 200:
                    raise RuntimeError(r.status)
                r.read()
    with ThreadPoolExecutor(max_workers=a.workers) as pool:
        list(pool.map(device, range(a.devices)))
    print(f"Seeded {a.devices} devices with {a.count} events each")

if __name__ == "__main__":
    main()
