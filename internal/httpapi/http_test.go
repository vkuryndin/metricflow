package httpapi_test

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/vkuryndin/metricflow/internal/analytics"
	"github.com/vkuryndin/metricflow/internal/engine"
	"github.com/vkuryndin/metricflow/internal/httpapi"
	"github.com/vkuryndin/metricflow/internal/teststore"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

const valid = `{"device_id":"iot-01","timestamp":"2026-01-01T00:00:00Z","cpu":45,"rps":1000}`

func request(h http.Handler, method, path, body, typ string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	if typ != "" {
		r.Header.Set("Content-Type", typ)
	}
	h.ServeHTTP(w, r)
	return w
}
func fixture(t *testing.T) http.Handler {
	t.Helper()
	e := engine.New(teststore.New(), nil, engine.Options{Workers: 4, Queue: 100, CASRetries: 32, CacheEnabled: true, CacheTTL: time.Minute})
	t.Cleanup(e.Close)
	return httpapi.New(e, nil, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("metric 1\n")) }), time.Second, nil)
}
func TestHTTPFlow(t *testing.T) {
	h := fixture(t)
	for _, c := range []struct {
		method, path, body, typ string
		code                    int
	}{{"GET", "/healthz", "", "", 200}, {"GET", "/readyz", "", "", 200}, {"GET", "/metrics", "", "", 200}, {"GET", "/analyze?device_id=iot-01", "", "", 404}, {"POST", "/analyze", valid, "application/json", 200}, {"GET", "/analyze?device_id=iot-01", "", "", 200}, {"GET", "/analyze?device_id=other", "", "", 404}, {"GET", "/analyze", "", "", 400}, {"GET", "/analyze?device_id=a&device_id=b", "", "", 400}, {"PUT", "/analyze", "", "", 405}, {"POST", "/healthz", "", "", 405}, {"POST", "/readyz", "", "", 405}, {"POST", "/metrics", "", "", 405}, {"GET", "/bad", "", "", 404}} {
		t.Run(c.method+c.path, func(t *testing.T) {
			w := request(h, c.method, c.path, c.body, c.typ)
			if w.Code != c.code {
				t.Fatalf("status %d want %d: %s", w.Code, c.code, w.Body.String())
			}
			if c.path == "/analyze" && c.code == 200 {
				var r analytics.Result
				if e := json.Unmarshal(w.Body.Bytes(), &r); e != nil || r.Sequence != 1 || r.CPU.Actual != 45 || r.Ready {
					t.Fatal(r, e)
				}
			}
		})
	}
}
func TestValidation(t *testing.T) {
	h := fixture(t)
	cases := []struct {
		name, body, typ string
		code            int
	}{{"empty", "", "application/json", 400}, {"malformed", "{", "application/json", 400}, {"null", "null", "application/json", 400}, {"missing_cpu", strings.Replace(valid, `"cpu":45,`, "", 1), "application/json", 400}, {"missing_rps", strings.Replace(valid, `,"rps":1000`, "", 1), "application/json", 400}, {"missing_id", strings.Replace(valid, `"device_id":"iot-01",`, "", 1), "application/json", 400}, {"null_field", strings.Replace(valid, `"cpu":45`, `"cpu":null`, 1), "application/json", 400}, {"cpu_negative", strings.Replace(valid, `"cpu":45`, `"cpu":-1`, 1), "application/json", 400}, {"cpu_high", strings.Replace(valid, `"cpu":45`, `"cpu":101`, 1), "application/json", 400}, {"rps_negative", strings.Replace(valid, `"rps":1000`, `"rps":-1`, 1), "application/json", 400}, {"rps_high", strings.Replace(valid, `"rps":1000`, `"rps":1000000001`, 1), "application/json", 400}, {"bad_time", strings.Replace(valid, "2026-01-01T00:00:00Z", "bad", 1), "application/json", 400}, {"future_time", strings.Replace(valid, "2026-01-01T00:00:00Z", "2500-01-01T00:00:00Z", 1), "application/json", 400}, {"bad_id", strings.Replace(valid, "iot-01", "bad id", 1), "application/json", 400}, {"unknown", strings.TrimSuffix(valid, "}") + `,"extra":1}`, "application/json", 400}, {"trailing", valid + " {}", "application/json", 400}, {"large", valid + strings.Repeat(" ", 5000), "application/json", 413}, {"wrong_media", valid, "text/plain", 415}, {"missing_media", valid, "", 415}, {"with_charset", valid, "application/json; charset=utf-8", 200}, {"zero_values", strings.Replace(strings.Replace(valid, "45", "0", 1), "1000", "0", 1), "application/json", 200}}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			w := request(h, "POST", "/analyze", c.body, c.typ)
			if w.Code != c.code {
				t.Fatalf("got %d want %d %s", w.Code, c.code, w.Body.String())
			}
		})
	}
}

type stub struct{ err error }

func (s stub) Submit(context.Context, analytics.Event) ([]byte, error) { return nil, s.err }
func (s stub) Latest(context.Context, string) ([]byte, error)          { return nil, s.err }
func (s stub) Ready(context.Context) error                             { return s.err }

type monitor struct {
	method, route string
	status        int
	calls         int
}

func (m *monitor) HTTP(method, route string, status int, _ time.Duration) {
	m.method = method
	m.route = route
	m.status = status
	m.calls++
}
func TestErrorsAndMetrics(t *testing.T) {
	for _, c := range []struct {
		err  error
		code int
	}{{engine.ErrStorage, 503}, {engine.ErrBusy, 503}, {engine.ErrConflict, 503}, {engine.ErrClosed, 503}, {engine.ErrInvalid, 400}, {engine.ErrNotFound, 404}, {context.DeadlineExceeded, 504}, {context.Canceled, 503}, {errors.New("unexpected"), 500}} {
		m := &monitor{}
		h := httpapi.New(stub{c.err}, m, nil, time.Second, nil)
		w := request(h, "POST", "/analyze", valid, "application/json")
		if w.Code != c.code || m.status != c.code || m.route != "/analyze" || m.method != "POST" || m.calls != 1 {
			t.Fatal(w.Code, m)
		}
		if strings.Contains(w.Body.String(), "unexpected") {
			t.Fatal("leaked error")
		}
	}
	m := &monitor{}
	h := httpapi.New(stub{engine.ErrStorage}, m, nil, time.Second, nil)
	if w := request(h, "GET", "/readyz", "", ""); w.Code != 503 {
		t.Fatal(w.Code)
	}
	request(h, "STRANGE", "/random123", "", "")
	if m.route != "other" || m.method != "OTHER" {
		t.Fatal(m)
	}
	n := m.calls
	if w := request(h, "GET", "/metrics", "", ""); w.Code != 503 || m.calls != n {
		t.Fatal(w.Code, m)
	}
}
