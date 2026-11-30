// Package httpapi provides the JSON API and bounded request instrumentation.
package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"sync"
	"time"

	"github.com/vkuryndin/metricflow/internal/analytics"
	"github.com/vkuryndin/metricflow/internal/engine"
)

const MaxBody = 4096

type Analyzer interface {
	Submit(context.Context, analytics.Event) ([]byte, error)
	Latest(context.Context, string) ([]byte, error)
	Ready(context.Context) error
}
type Monitor interface {
	HTTP(method, route string, status int, elapsed time.Duration)
}
type API struct {
	service Analyzer
	monitor Monitor
	metrics http.Handler
	timeout time.Duration
	logger  *slog.Logger
	limiter *Limiter
}

func New(service Analyzer, monitor Monitor, metrics http.Handler, timeout time.Duration, logger *slog.Logger) http.Handler {
	if logger == nil {
		logger = slog.Default()
	}
	return NewLimited(service, monitor, metrics, timeout, logger, nil)
}

// NewLimited optionally applies a shared per-process limiter to both analysis methods.
func NewLimited(service Analyzer, monitor Monitor, metrics http.Handler, timeout time.Duration, logger *slog.Logger, limiter *Limiter) http.Handler {
	if logger == nil {
		logger = slog.Default()
	}
	return &API{service: service, monitor: monitor, metrics: metrics, timeout: timeout, logger: logger, limiter: limiter}
}

type recorder struct {
	http.ResponseWriter
	status int
}

func (r *recorder) WriteHeader(code int) {
	if r.status != 0 {
		return
	}
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}
func (r *recorder) Write(b []byte) (int, error) {
	if r.status == 0 {
		r.WriteHeader(http.StatusOK)
	}
	return r.ResponseWriter.Write(b)
}

// Like UserFlow, return wrappers to the pool only after synchronous handling.
var recorderPool = sync.Pool{New: func() any { return new(recorder) }}

func (r *recorder) WriteString(s string) (int, error) {
	if r.status == 0 {
		r.WriteHeader(http.StatusOK)
	}
	return io.WriteString(r.ResponseWriter, s)
}
func (r *recorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }
func methodLabel(m string) string {
	switch m {
	case "GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS":
		return m
	default:
		return "OTHER"
	}
}

func (a *API) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	rw := recorderPool.Get().(*recorder)
	rw.ResponseWriter = w
	rw.status = 0
	defer func() { rw.ResponseWriter = nil; rw.status = 0; recorderPool.Put(rw) }()
	route := "other"
	switch r.URL.Path {
	case "/analyze", "/healthz", "/readyz", "/metrics":
		route = r.URL.Path
	}
	if a.monitor != nil && route != "/metrics" {
		defer func() {
			code := rw.status
			if code == 0 {
				code = 200
			}
			a.monitor.HTTP(methodLabel(r.Method), route, code, time.Since(start))
		}()
	}
	if route == "other" {
		fail(rw, 404, "not_found")
		return
	}
	if route == "/metrics" {
		if r.Method != "GET" {
			rw.Header().Set("Allow", "GET")
			fail(rw, 405, "method_not_allowed")
			return
		}
		if a.metrics == nil {
			fail(rw, 503, "metrics_unavailable")
			return
		}
		a.metrics.ServeHTTP(rw, r)
		return
	}
	switch route {
	case "/healthz":
		if r.Method != "GET" {
			rw.Header().Set("Allow", "GET")
			fail(rw, 405, "method_not_allowed")
			return
		}
		writeString(rw, 200, `{"status":"ok"}`)
	case "/readyz":
		if r.Method != "GET" {
			rw.Header().Set("Allow", "GET")
			fail(rw, 405, "method_not_allowed")
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), a.timeout)
		defer cancel()
		if err := a.service.Ready(ctx); err != nil {
			a.handleError(rw, err)
			return
		}
		writeString(rw, 200, `{"status":"ready"}`)
	case "/analyze":
		if r.Method != "GET" && r.Method != "POST" {
			rw.Header().Set("Allow", "GET, POST")
			fail(rw, 405, "method_not_allowed")
			return
		}
		if a.limiter != nil && !a.limiter.Allow() {
			rw.Header().Set("Retry-After", "1")
			fail(rw, 429, "rate_limited")
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), a.timeout)
		defer cancel()
		switch r.Method {
		case "POST":
			a.post(ctx, rw, r)
		case "GET":
			ids := r.URL.Query()["device_id"]
			if len(ids) != 1 || !engine.ValidID(ids[0]) {
				fail(rw, 400, "invalid_device_id")
				return
			}
			data, err := a.service.Latest(ctx, ids[0])
			if err != nil {
				a.handleError(rw, err)
				return
			}
			write(rw, 200, data)
		}
	}
}

type input struct {
	DeviceID  *string    `json:"device_id"`
	Timestamp *time.Time `json:"timestamp"`
	CPU       *float64   `json:"cpu"`
	RPS       *float64   `json:"rps"`
}

func (a *API) post(ctx context.Context, w http.ResponseWriter, r *http.Request) {
	typ, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || typ != "application/json" {
		fail(w, 415, "expected_application_json")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, MaxBody)
	defer r.Body.Close()
	d := json.NewDecoder(r.Body)
	d.DisallowUnknownFields()
	var v input
	if err = d.Decode(&v); err != nil {
		decodeError(w, err)
		return
	}
	var trailing any
	if err = d.Decode(&trailing); err != io.EOF {
		if err == nil {
			err = errors.New("multiple JSON values")
		}
		decodeError(w, err)
		return
	}
	if v.DeviceID == nil || v.Timestamp == nil || v.CPU == nil || v.RPS == nil {
		fail(w, 400, "missing_required_field")
		return
	}
	event := analytics.Event{DeviceID: *v.DeviceID, Timestamp: *v.Timestamp, CPU: *v.CPU, RPS: *v.RPS}
	if !engine.ValidEvent(event) {
		fail(w, 400, "invalid_telemetry")
		return
	}
	data, err := a.service.Submit(ctx, event)
	if err != nil {
		a.handleError(w, err)
		return
	}
	write(w, 200, data)
}
func decodeError(w http.ResponseWriter, err error) {
	var max *http.MaxBytesError
	if errors.As(err, &max) {
		fail(w, 413, "body_too_large")
		return
	}
	fail(w, 400, "invalid_json")
}
func (a *API) handleError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, engine.ErrInvalid):
		fail(w, 400, "invalid_telemetry")
	case errors.Is(err, engine.ErrNotFound):
		fail(w, 404, "device_not_found")
	case errors.Is(err, context.DeadlineExceeded):
		fail(w, 504, "request_timeout")
	case errors.Is(err, context.Canceled):
		fail(w, 503, "request_cancelled")
	case errors.Is(err, engine.ErrBusy), errors.Is(err, engine.ErrConflict), errors.Is(err, engine.ErrClosed):
		w.Header().Set("Retry-After", "1")
		fail(w, 503, "service_busy")
	case errors.Is(err, engine.ErrStorage):
		fail(w, 503, "storage_unavailable") // do not expose Redis addresses/passwords
	default:
		a.logger.Error("unexpected request failure", "type", "internal_error")
		fail(w, 500, "internal_error")
	}
}
func write(w http.ResponseWriter, code int, b []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_, _ = w.Write(b)
}
func writeString(w http.ResponseWriter, code int, body string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_, _ = io.WriteString(w, body)
}

// All error messages are fixed internal identifiers. Marshal once, not per request.
var errorBodies = func() map[string]string {
	out := make(map[string]string)
	for _, msg := range []string{"not_found", "method_not_allowed", "metrics_unavailable", "invalid_device_id", "rate_limited", "expected_application_json", "missing_required_field", "invalid_telemetry", "body_too_large", "invalid_json", "device_not_found", "request_timeout", "request_cancelled", "service_busy", "storage_unavailable", "internal_error"} {
		b, _ := json.Marshal(struct {
			Error string `json:"error"`
		}{msg})
		out[msg] = string(b)
	}
	return out
}()

func fail(w http.ResponseWriter, code int, message string) {
	if body, ok := errorBodies[message]; ok {
		writeString(w, code, body)
		return
	}
	b, _ := json.Marshal(struct {
		Error string `json:"error"`
	}{message})
	write(w, code, b)
}
