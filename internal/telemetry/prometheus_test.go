package telemetry

import (
	"bytes"
	"errors"
	"github.com/vkuryndin/metricflow/internal/analytics"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestMetricsExposition(t *testing.T) {
	m := New()
	m.RegisterQueue(func() int { return 7 })
	m.HTTP("POST", "/analyze", 200, 3*time.Millisecond)
	m.HTTP("GET", "/analyze", 404, time.Millisecond)
	m.CacheLookup(true)
	m.CacheLookup(false)
	m.Conflict()
	m.Rejected()
	m.Redis("cas", time.Millisecond, nil)
	m.Redis("ping", time.Millisecond, errors.New("unavailable"))
	m.SetCacheEnabled(true)
	z := 3.0
	m.Processed(analytics.Result{Ready: true, Anomaly: true, CPU: analytics.Signal{Actual: 90, RollingAverage: 45, ForecastNext: 45, ZScore: &z, Anomaly: true}})
	m.Processed(analytics.Result{Ready: false})
	w := httptest.NewRecorder()
	m.Handler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	if w.Code != 200 {
		t.Fatal(w.Code)
	}
	for _, line := range []string{`metricflow_http_requests_total{method="POST",route="/analyze",status="200"} 1`, `metricflow_http_requests_total{method="GET",route="/analyze",status="404"} 1`, `metricflow_http_request_duration_seconds_count{method="POST",route="/analyze"} 1`, `metricflow_events_processed_total 2`, `metricflow_events_evaluated_total 1`, `metricflow_anomalies_total 1`, `metricflow_signal_anomalies_total{signal="cpu"} 1`, `metricflow_signal_anomalies_total{signal="rps"} 0`, `metricflow_cache_lookups_total{outcome="hit"} 1`, `metricflow_cache_lookups_total{outcome="miss"} 1`, `metricflow_cas_conflicts_total 1`, `metricflow_queue_rejected_total 1`, `metricflow_queue_depth 7`, `go_goroutines `, `metricflow_cache_enabled 1`, `metricflow_redis_operations_total{operation="cas",outcome="ok"} 1`, `metricflow_redis_operations_total{operation="ping",outcome="error"} 1`, `metricflow_redis_operation_duration_seconds_count{operation="cas"} 1`, `metricflow_last_observation{kind="z_score_defined",signal="cpu"} 0`} {
		if !strings.Contains(w.Body.String(), line) {
			t.Errorf("missing %q", line)
		}
	}
}
func TestSeparateRegistries(t *testing.T) {
	a, b := New(), New()
	a.Rejected()
	w := httptest.NewRecorder()
	b.Handler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	if !strings.Contains(w.Body.String(), "metricflow_queue_rejected_total 0") {
		t.Fatal("registry leaked")
	}
}

func TestAnomalyLogSampling(t *testing.T) {
	var out bytes.Buffer
	m := New()
	m.SetAnomalyLogger(slog.New(slog.NewJSONHandler(&out, nil)))
	r := analytics.Result{DeviceID: "iot-01", Sequence: 51, Ready: true, Anomaly: true, CPU: analytics.Signal{Actual: 90, Anomaly: true}}
	m.Processed(r)
	m.Processed(r)
	if strings.Count(out.String(), "telemetry anomaly") != 1 || !strings.Contains(out.String(), "iot-01") {
		t.Fatal(out.String())
	}
	w := httptest.NewRecorder()
	m.Handler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	if !strings.Contains(w.Body.String(), "metricflow_anomalies_total 2") {
		t.Fatal("sampling changed counter")
	}
}
