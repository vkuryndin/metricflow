package httpapi_test

import (
	"github.com/vkuryndin/metricflow/internal/engine"
	"github.com/vkuryndin/metricflow/internal/httpapi"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestSharedLimiterAndHealthExemption(t *testing.T) {
	m := &monitor{}
	h := httpapi.NewLimited(stub{engine.ErrNotFound}, m, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("metrics")) }), time.Second, nil, httpapi.NewLimiter(0.001, 2))
	for _, c := range []struct {
		method, path, body, typ string
		code                    int
	}{
		{"PUT", "/analyze", "", "", 405},
		{"GET", "/healthz", "", "", 200},
		{"GET", "/analyze?device_id=a", "", "", 404},
		{"POST", "/analyze", valid, "application/json", 404},
		{"GET", "/analyze?device_id=a", "", "", 429},
		{"POST", "/analyze", valid, "application/json", 429},
		{"GET", "/readyz", "", "", 404},
		{"GET", "/metrics", "", "", 200},
	} {
		w := request(h, c.method, c.path, c.body, c.typ)
		if w.Code != c.code {
			t.Fatalf("%s %s: %d != %d", c.method, c.path, w.Code, c.code)
		}
		if c.code == 429 && (w.Header().Get("Retry-After") != "1" || w.Body.String() != `{"error":"rate_limited"}` || m.status != 429) {
			t.Fatal(w.Body.String(), m)
		}
	}
}
func TestPooledRecorderConcurrentStatusIsolation(t *testing.T) {
	h := httpapi.New(stub{engine.ErrNotFound}, nil, nil, time.Second, nil)
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				w := request(h, "GET", "/healthz", "", "")
				if w.Code != 200 || w.Body.String() != `{"status":"ok"}` {
					t.Error(w.Code, w.Body.String())
				}
				w = request(h, "GET", "/no-such-route", "", "")
				if w.Code != 404 || w.Body.String() != `{"error":"not_found"}` {
					t.Error(w.Code, w.Body.String())
				}
			}
		}()
	}
	wg.Wait()
}
func BenchmarkHTTPHealth(b *testing.B) {
	h := httpapi.New(stub{}, nil, nil, time.Second, nil)
	r := httptest.NewRequest("GET", "/healthz", nil)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != 200 {
			b.Fatal(w.Code)
		}
	}
}
func BenchmarkHTTPRejected(b *testing.B) {
	h := httpapi.NewLimited(stub{}, nil, nil, time.Second, nil, httpapi.NewLimiter(0.000001, 1))
	r := httptest.NewRequest("GET", "/analyze?device_id=a", strings.NewReader(""))
	h.ServeHTTP(httptest.NewRecorder(), r)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != 429 {
			b.Fatal(w.Code)
		}
	}
}
