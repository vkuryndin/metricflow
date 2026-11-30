package telemetry

import (
	"errors"
	"github.com/vkuryndin/metricflow/internal/analytics"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestCachedMetricHandlesConcurrent(t *testing.T) {
	m := New()
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				m.HTTP("POST", "/analyze", 200, time.Millisecond)
				m.CacheLookup(true)
				m.Redis("cas", time.Millisecond, nil)
			}
		}()
	}
	wg.Wait()
	w := httptest.NewRecorder()
	m.Handler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	body := w.Body.String()
	for _, v := range []string{`metricflow_http_requests_total{method="POST",route="/analyze",status="200"} 1600`, `metricflow_http_request_duration_seconds_count{method="POST",route="/analyze"} 1600`, `metricflow_cache_lookups_total{outcome="hit"} 1600`, `metricflow_redis_operations_total{operation="cas",outcome="ok"} 1600`} {
		if !strings.Contains(body, v) {
			t.Errorf("missing %s", v)
		}
	}
	if strings.Contains(body, `status="429"`) {
		t.Fatal("unobserved status registered")
	}
	m.HTTP("POST", "/analyze", 429, time.Millisecond)
	m.HTTP("evil-method", "/random-user-path", 999, time.Millisecond)
	w = httptest.NewRecorder()
	m.Handler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	body = w.Body.String()
	if !strings.Contains(body, `status="429"} 1`) || !strings.Contains(body, `method="OTHER",route="other",status="0"} 1`) || strings.Contains(body, "random-user-path") {
		t.Fatal("bad status or labels")
	}
}
func BenchmarkHTTPMetrics(b *testing.B) {
	for _, name := range []string{"cached", "vector_lookup_reference"} {
		b.Run(name, func(b *testing.B) {
			m := New()
			m.HTTP("POST", "/analyze", 200, time.Millisecond)
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					if name == "cached" {
						m.HTTP("POST", "/analyze", 200, time.Millisecond)
					} else {
						m.requests.WithLabelValues("POST", "/analyze", "200").Inc()
						m.latency.WithLabelValues("POST", "/analyze").Observe(.001)
					}
				}
			})
		})
	}
}
func BenchmarkProcessedMetrics(b *testing.B) {
	m := New()
	r := analytics.Result{Ready: true}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			m.Processed(r)
		}
	})
}
func BenchmarkRedisMetrics(b *testing.B) {
	m := New()
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			m.Redis("cas", time.Millisecond, nil)
		}
	})
}

func TestCacheRefillMetrics(t *testing.T) {
	m := New()
	m.Redis("fill_cache", time.Millisecond, nil)
	m.Redis("fill_cache", time.Millisecond, errors.New("unavailable"))
	w := httptest.NewRecorder()
	m.Handler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	for _, value := range []string{`metricflow_redis_operations_total{operation="fill_cache",outcome="ok"} 1`, `metricflow_redis_operations_total{operation="fill_cache",outcome="error"} 1`, `metricflow_redis_operation_duration_seconds_count{operation="fill_cache"} 2`} {
		if !strings.Contains(w.Body.String(), value) {
			t.Errorf("missing %s", value)
		}
	}
}
