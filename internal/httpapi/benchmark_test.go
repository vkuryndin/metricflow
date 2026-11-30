package httpapi_test

import (
	"context"
	"fmt"
	"github.com/vkuryndin/metricflow/internal/analytics"
	"github.com/vkuryndin/metricflow/internal/engine"
	"github.com/vkuryndin/metricflow/internal/httpapi"
	"github.com/vkuryndin/metricflow/internal/teststore"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func BenchmarkHTTPPostMemory(b *testing.B) {
	e := engine.New(teststore.New(), nil, engine.Options{Workers: 4, Queue: 128, CASRetries: 32, CacheEnabled: true, CacheTTL: time.Minute})
	defer e.Close()
	h := httpapi.New(e, nil, nil, time.Second, nil)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r := httptest.NewRequest("POST", "/analyze", strings.NewReader(valid))
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != 200 {
			b.Fatal(w.Code)
		}
	}
}

func BenchmarkHTTPGetMemory(b *testing.B) {
	for _, cache := range []bool{true, false} {
		b.Run(fmt.Sprintf("cache_%t", cache), func(b *testing.B) {
			e := engine.New(teststore.New(), nil, engine.Options{Workers: 4, Queue: 128, CASRetries: 32, CacheEnabled: cache, CacheTTL: time.Minute})
			defer e.Close()
			for i := 0; i < 51; i++ {
				if _, err := e.Submit(context.Background(), analytics.Event{DeviceID: "iot-01", Timestamp: time.Unix(1700000000, 0), CPU: 45, RPS: 1000}); err != nil {
					b.Fatal(err)
				}
			}
			h := httpapi.New(e, nil, nil, time.Second, nil)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				r := httptest.NewRequest("GET", "/analyze?device_id=iot-01", nil)
				w := httptest.NewRecorder()
				h.ServeHTTP(w, r)
				if w.Code != 200 {
					b.Fatal(w.Code)
				}
			}
		})
	}
}
