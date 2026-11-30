"""MetricFlow: 100 simulated devices, target 500 POST requests/s."""

import math
from datetime import datetime, timezone
from itertools import count

from gevent import sleep
from locust import FastHttpUser, constant_throughput, task


DEVICES = 100
REQUESTS_PER_USER = 5
_device_ids = count()


class MetricFlowUser(FastHttpUser):
    wait_time = constant_throughput(REQUESTS_PER_USER)
    connection_timeout = 5.0
    network_timeout = 5.0

    def on_start(self):
        self.device_index = next(_device_ids)
        self.device_id = f"locust-iot-{self.device_index:03d}"
        self.sequence = 0
        sleep((self.device_index % DEVICES) / (DEVICES * REQUESTS_PER_USER))

    @task
    def submit_telemetry(self):
        # Match the Go load generator's waveform and periodic CPU spikes.
        index = self.sequence * DEVICES + self.device_index
        wave = math.sin(index / 50)
        cpu = 90.0 if self.sequence % 113 == 57 else 45 + 2 * wave
        self.sequence += 1
        payload = {
            "device_id": self.device_id,
            "timestamp": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
            "cpu": cpu,
            "rps": 1000 + 30 * wave,
        }
        with self.client.post(
            "/analyze", json=payload, catch_response=True, allow_redirects=False
        ) as response:
            if response.status_code != 200:
                response.failure(f"HTTP {response.status_code}")
