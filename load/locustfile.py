"""Supplementary POST/GET/mixed HTTP load scenario without anomaly scoring.
Use scripts/locustfile.py for the main POST and anomaly experiments.
Each Locust user owns one virtual device.
"""
import itertools
import math
import os
import random
from datetime import datetime, timezone
from locust import HttpUser, task, constant_throughput

USERS = int(os.getenv("LOAD_USERS", "100"))
TARGET_RPS = float(os.getenv("TARGET_RPS", "1000"))
MODE = os.getenv("LOAD_MODE", "post").lower()
PREFIX = os.getenv("DEVICE_PREFIX", "locust")
if USERS < 1 or TARGET_RPS <= 0 or MODE not in ("post", "get", "mixed"):
    raise ValueError("invalid LOAD_USERS, TARGET_RPS or LOAD_MODE")
ids = itertools.count()

class Device(HttpUser):
    wait_time = constant_throughput(TARGET_RPS / USERS)

    def on_start(self):
        self.index = next(ids)
        self.device_id = f"{PREFIX}-{self.index:04d}"
        self.rng = random.Random(2026 + self.index)
        self.sequence = 0

    @task
    def telemetry(self):
        self.sequence += 1
        if MODE == "get" or (MODE == "mixed" and self.sequence > 2 and self.sequence % 4 == 0):
            with self.client.get("/analyze", params={"device_id": self.device_id}, name="GET /analyze", catch_response=True, timeout=5) as response:
                if response.status_code == 200:
                    try:
                        data = response.json()
                        if data["device_id"] != self.device_id or data["sequence"] < 1:
                            response.failure("unexpected result")
                    except (ValueError, KeyError, TypeError):
                        response.failure("invalid result JSON")
            return
        cpu = 45 + 2 * math.sin(self.sequence / 180) + self.rng.gauss(0, 1.4)
        rps = 1000 + 45 * math.sin(self.sequence / 180) + self.rng.gauss(0, 28)
        if self.sequence % 113 == 57:
            cpu = 90
        event = {"device_id": self.device_id, "timestamp": datetime.now(timezone.utc).isoformat(), "cpu": cpu, "rps": rps}
        with self.client.post("/analyze", json=event, name="POST /analyze", catch_response=True, timeout=5) as response:
            if response.status_code == 200:
                try:
                    data = response.json()
                    if data["device_id"] != self.device_id or data["sequence"] < 1:
                        response.failure("unexpected result")
                except (ValueError, KeyError, TypeError):
                    response.failure("invalid result JSON")
