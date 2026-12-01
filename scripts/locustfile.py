"""MetricFlow: POST load and anomaly scoring for 100 simulated devices by default."""

import json
import math
import os
from datetime import datetime, timezone
from itertools import count
from pathlib import Path

from gevent import sleep
from locust import FastHttpUser, constant_throughput, events, task

DEVICES = 100
REQUESTS_PER_USER = float(os.getenv("METRICFLOW_REQUESTS_PER_USER", "11"))
if not math.isfinite(REQUESTS_PER_USER) or REQUESTS_PER_USER <= 0:
    raise ValueError("METRICFLOW_REQUESTS_PER_USER must be finite and positive")
_device_ids = count()


def ratio(n, d):
    return n / d if d else None


class AnomalyStats:
    """Event-level ground truth: CPU spikes are labelled before the request."""

    def __init__(self):
        self.counts = dict.fromkeys((
            "sent_events", "sent_anomalies", "http_failed_events",
            "http_failed_anomalies", "invalid_responses", "invalid_anomaly_responses",
            "warmup_events", "warmup_anomalies", "evaluated_events",
            "expected_anomalies", "detected_anomalies", "true_positive",
            "false_positive", "false_negative", "true_negative",
        ), 0)

    def add(self, expected, state, detected=False):
        c = self.counts
        c["sent_events"] += 1
        c["sent_anomalies"] += int(expected)
        if state == "http_failed":
            c["http_failed_events"] += 1
            c["http_failed_anomalies"] += int(expected)
        elif state == "invalid_response":
            c["invalid_responses"] += 1
            c["invalid_anomaly_responses"] += int(expected)
        elif state == "warmup":
            c["warmup_events"] += 1
            c["warmup_anomalies"] += int(expected)
        elif state == "evaluated":
            c["evaluated_events"] += 1
            c["expected_anomalies"] += int(expected)
            c["detected_anomalies"] += int(detected)
            key = ("true_positive" if detected else "false_negative") if expected else (
                "false_positive" if detected else "true_negative")
            c[key] += 1
        else:
            raise ValueError(f"Unknown observation state: {state}")

    def report(self):
        c = self.counts.copy()
        tp, fp, fn, tn = (c[k] for k in (
            "true_positive", "false_positive", "false_negative", "true_negative"))
        c.update(recall=ratio(tp, tp + fn), precision=ratio(tp, tp + fp),
                 false_positive_rate=ratio(fp, fp + tn),
                 accuracy=ratio(tp + tn, tp + fp + fn + tn))
        return c


_stats = AnomalyStats()


def observe_response(result, payload):
    """Validate the response belongs to this POST, then score its combined flag."""
    if not isinstance(result, dict):
        raise ValueError("expected object")
    if result["device_id"] != payload["device_id"] or (
        datetime.fromisoformat(result["timestamp"].replace("Z", "+00:00"))
        != datetime.fromisoformat(payload["timestamp"].replace("Z", "+00:00"))
    ):
        raise ValueError("response identity mismatch")
    ready, detected, baseline = result["ready"], result["anomaly"], result["baseline_size"]
    cpu, rps = result["cpu"], result["rps"]
    if (type(ready) is not bool or type(detected) is not bool or
        type(baseline) is not int or not 0 <= baseline <= 50 or
        ready != (baseline == 50) or
        type(cpu["anomaly"]) is not bool or type(rps["anomaly"]) is not bool or
        type(cpu["actual"]) not in (int, float) or type(rps["actual"]) not in (int, float) or
        cpu["actual"] != payload["cpu"] or rps["actual"] != payload["rps"] or
        detected != (cpu["anomaly"] or rps["anomaly"])):
        raise ValueError("invalid analytics result")
    return ("evaluated", detected) if ready else ("warmup", False)


@events.test_start.add_listener
def on_test_start(environment, **kwargs):
    global _stats, _device_ids
    _stats = AnomalyStats()
    _device_ids = count()


@events.test_stop.add_listener
def on_test_stop(environment, **kwargs):
    report = _stats.report()
    text = json.dumps({"anomaly_stats": report}, indent=2)
    print("\nMetricFlow anomaly statistics:\n" + text, flush=True)
    # Optional, explicit output path for the single-process run.
    output = os.environ.get("METRICFLOW_ANOMALY_REPORT")
    if output:
        path = Path(output)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text + "\n", encoding="utf-8")
    if report["invalid_responses"]:
        environment.process_exit_code = 1


class MetricFlowUser(FastHttpUser):
    wait_time = constant_throughput(REQUESTS_PER_USER)
    connection_timeout = 5.0
    network_timeout = 5.0

    def on_start(self):
        self.device_index = next(_device_ids)
        prefix = os.environ.get("METRICFLOW_DEVICE_PREFIX", "locust-iot")
        self.device_id = f"{prefix}-{self.device_index:03d}"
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
        expected = cpu == 90.0
        # Keep HTTP results separate from anomaly classification. A failed HTTP
        # request is not a detector false negative; warmup is not scored either.
        with self.client.post(
            "/analyze", json=payload, catch_response=True, allow_redirects=False
        ) as response:
            if response.status_code != 200:
                _stats.add(expected, "http_failed")
                response.failure(f"HTTP {response.status_code}")
            else:
                try:
                    state, detected = observe_response(response.json(), payload)
                except (ValueError, KeyError, TypeError, AttributeError):
                    _stats.add(expected, "invalid_response")
                    response.failure("invalid analytics result")
                else:
                    _stats.add(expected, state, detected)
