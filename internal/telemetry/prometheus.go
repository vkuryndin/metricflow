// Package telemetry instruments the service using the official Prometheus client.
package telemetry

import (
	"log/slog"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/vkuryndin/metricflow/internal/analytics"
)

type Metrics struct {
	registry                                         *prometheus.Registry
	requests                                         *prometheus.CounterVec
	latency                                          *prometheus.HistogramVec
	processed, ready, anomalies, conflicts, rejected prometheus.Counter
	signals, cache                                   *prometheus.CounterVec
	last                                             *prometheus.GaugeVec
	redisOps                                         *prometheus.CounterVec
	redisLatency                                     *prometheus.HistogramVec
	cacheEnabled                                     prometheus.Gauge
	anomalyLogger                                    *slog.Logger
	lastLog                                          atomic.Int64
	// Fixed label space: reuse handles, never cache arbitrary user strings.
	http          [5][8][600]atomic.Pointer[httpHandles]
	signalHandles [2]signalHandles
	cacheHandles  [2]prometheus.Counter
	redisHandles  [6]redisHandles
}

type httpHandles struct {
	requests prometheus.Counter
	latency  prometheus.Observer
}
type signalHandles struct {
	anomalies                             prometheus.Counter
	actual, average, forecast, z, defined prometheus.Gauge
}
type redisHandles struct {
	ok, failed prometheus.Counter
	latency    prometheus.Observer
}

func New() *Metrics {
	m := &Metrics{registry: prometheus.NewRegistry(),
		requests:     prometheus.NewCounterVec(prometheus.CounterOpts{Name: "metricflow_http_requests_total", Help: "HTTP requests by bounded route, method and status."}, []string{"method", "route", "status"}),
		latency:      prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "metricflow_http_request_duration_seconds", Help: "HTTP request duration in seconds.", Buckets: []float64{.00025, .0005, .001, .002, .005, .01, .02, .05, .1, .25, .5, 1, 3}}, []string{"method", "route"}),
		processed:    prometheus.NewCounter(prometheus.CounterOpts{Name: "metricflow_events_processed_total", Help: "Successfully committed telemetry events."}),
		ready:        prometheus.NewCounter(prometheus.CounterOpts{Name: "metricflow_events_evaluated_total", Help: "Committed telemetry events with a full baseline."}),
		anomalies:    prometheus.NewCounter(prometheus.CounterOpts{Name: "metricflow_anomalies_total", Help: "Committed anomalous events, counted once per event."}),
		conflicts:    prometheus.NewCounter(prometheus.CounterOpts{Name: "metricflow_cas_conflicts_total", Help: "Redis optimistic concurrency conflicts."}),
		rejected:     prometheus.NewCounter(prometheus.CounterOpts{Name: "metricflow_queue_rejected_total", Help: "Requests rejected because worker queue is full."}),
		signals:      prometheus.NewCounterVec(prometheus.CounterOpts{Name: "metricflow_signal_anomalies_total", Help: "Anomalous signals by metric."}, []string{"signal"}),
		cache:        prometheus.NewCounterVec(prometheus.CounterOpts{Name: "metricflow_cache_lookups_total", Help: "Result cache lookups by outcome."}, []string{"outcome"}),
		redisOps:     prometheus.NewCounterVec(prometheus.CounterOpts{Name: "metricflow_redis_operations_total", Help: "Redis operations by bounded name and outcome."}, []string{"operation", "outcome"}),
		redisLatency: prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "metricflow_redis_operation_duration_seconds", Help: "Redis operation duration in seconds.", Buckets: []float64{.0001, .00025, .0005, .001, .002, .005, .01, .02, .05, .1, .25, .5, 1, 3}}, []string{"operation"}),
		cacheEnabled: prometheus.NewGauge(prometheus.GaugeOpts{Name: "metricflow_cache_enabled", Help: "Whether result cache is enabled."}),
		last:         prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "metricflow_last_observation", Help: "Latest processed value per pod and signal; not a per-device time series."}, []string{"signal", "kind"})}
	m.registry.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}), m.requests, m.latency, m.processed, m.ready, m.anomalies, m.conflicts, m.rejected, m.signals, m.cache, m.last, m.redisOps, m.redisLatency, m.cacheEnabled)
	for i, label := range []string{"cpu", "rps"} {
		m.signalHandles[i] = signalHandles{m.signals.WithLabelValues(label), m.last.WithLabelValues(label, "actual"), m.last.WithLabelValues(label, "rolling_average"), m.last.WithLabelValues(label, "forecast_next"), m.last.WithLabelValues(label, "z_score"), m.last.WithLabelValues(label, "z_score_defined")}
	}
	m.cacheHandles = [2]prometheus.Counter{m.cache.WithLabelValues("miss"), m.cache.WithLabelValues("hit")}
	for i, op := range []string{"get_state", "get_cache", "cas", "ping", "other", "fill_cache"} {
		m.redisHandles[i] = redisHandles{m.redisOps.WithLabelValues(op, "ok"), m.redisOps.WithLabelValues(op, "error"), m.redisLatency.WithLabelValues(op)}
	}
	return m
}
func (m *Metrics) RegisterQueue(length func() int) {
	m.registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "metricflow_queue_depth", Help: "Current number of queued jobs."}, func() float64 { return float64(length()) }))
}
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

// The lazy atomic handles mirror UserFlow's optimized WrapMethod. Only actual
// response statuses are registered; arbitrary paths and methods are normalized.
func (m *Metrics) HTTP(method, route string, status int, elapsed time.Duration) {
	ri, mi := 4, 7
	switch route {
	case "/analyze":
		ri = 0
	case "/healthz":
		ri = 1
	case "/readyz":
		ri = 2
	case "/metrics":
		ri = 3
	default:
		route = "other"
	}
	switch method {
	case "GET":
		mi = 0
	case "POST":
		mi = 1
	case "PUT":
		mi = 2
	case "DELETE":
		mi = 3
	case "PATCH":
		mi = 4
	case "HEAD":
		mi = 5
	case "OPTIONS":
		mi = 6
	default:
		method = "OTHER"
	}
	if status < 100 || status >= 600 {
		status = 0
	}
	cell := &m.http[ri][mi][status]
	h := cell.Load()
	if h == nil {
		h = &httpHandles{m.requests.WithLabelValues(method, route, strconv.Itoa(status)), m.latency.WithLabelValues(method, route)}
		if !cell.CompareAndSwap(nil, h) {
			h = cell.Load()
		}
	}
	h.requests.Inc()
	h.latency.Observe(elapsed.Seconds())
}
func (m *Metrics) Processed(r analytics.Result) {
	m.processed.Inc()
	if r.Ready {
		m.ready.Inc()
	}
	if r.Anomaly {
		m.anomalies.Inc()
		m.logAnomaly(r)
	}
	m.signalHandles[0].record(r.CPU)
	m.signalHandles[1].record(r.RPS)
}
func (h signalHandles) record(v analytics.Signal) {
	if v.Anomaly {
		h.anomalies.Inc()
	}
	h.actual.Set(v.Actual)
	h.average.Set(v.RollingAverage)
	h.forecast.Set(v.ForecastNext)
	if v.ZScore != nil {
		h.z.Set(*v.ZScore)
		h.defined.Set(1)
	} else {
		h.z.Set(0)
		h.defined.Set(0)
	}
}
func (m *Metrics) CacheLookup(hit bool) {
	if hit {
		m.cacheHandles[1].Inc()
	} else {
		m.cacheHandles[0].Inc()
	}
}
func (m *Metrics) Conflict() { m.conflicts.Inc() }
func (m *Metrics) Rejected() { m.rejected.Inc() }

func (m *Metrics) SetCacheEnabled(enabled bool) {
	if enabled {
		m.cacheEnabled.Set(1)
	} else {
		m.cacheEnabled.Set(0)
	}
}
func (m *Metrics) Redis(op string, elapsed time.Duration, err error) {
	i := 4
	switch op {
	case "get_state":
		i = 0
	case "get_cache":
		i = 1
	case "cas":
		i = 2
	case "ping":
		i = 3
	case "fill_cache":
		i = 5
	}
	h := m.redisHandles[i]
	if err != nil {
		h.failed.Inc()
	} else {
		h.ok.Inc()
	}
	h.latency.Observe(elapsed.Seconds())
}

// SetAnomalyLogger is called once before processing starts. The counters remain
// complete; log output is limited to one anomaly sample per second per pod.
func (m *Metrics) SetAnomalyLogger(logger *slog.Logger) { m.anomalyLogger = logger }
func (m *Metrics) logAnomaly(r analytics.Result) {
	if m.anomalyLogger == nil {
		return
	}
	now := time.Now().UnixNano()
	last := m.lastLog.Load()
	if now-last < int64(time.Second) || !m.lastLog.CompareAndSwap(last, now) {
		return
	}
	m.anomalyLogger.Info("telemetry anomaly", "device_id", r.DeviceID, "sequence", r.Sequence, "cpu", r.CPU.Actual, "rps", r.RPS.Actual, "cpu_anomaly", r.CPU.Anomaly, "rps_anomaly", r.RPS.Anomaly)
}
