// Controlled-rate standalone HTTP generator. No third-party dependencies.
// A Locust scenario is also provided for the formal assignment.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strings"
	"sync"
	"time"
)

// Bound catch-up after a scheduling pause; stale jobs count as dropped.
const maxDispatchDelay = 250 * time.Millisecond

type outcome struct {
	status      int
	ms          float64
	dispatchMS  float64
	totalMS     float64
	err         string
	dropped     bool
	observation *anomalyObservation
}
type telemetry struct {
	DeviceID  string    `json:"device_id"`
	Timestamp time.Time `json:"timestamp"`
	CPU       float64   `json:"cpu"`
	RPS       float64   `json:"rps"`
}

func payload(j task, id string, devices int) telemetry {
	wave := math.Sin(float64(j.index) / 50)
	cpu := 45 + 2*wave
	if (j.index/devices)%113 == 57 {
		cpu = 90
	}
	return telemetry{id, j.at.UTC(), cpu, 1000 + 30*wave}
}

// The synthetic label is independent of the detector: only CPU=90 is injected.
// Score the combined event-level anomaly flag, as in internal/quality.
type anomalyObservation struct {
	expected bool
	state    string // http_failed, invalid_response, warmup, evaluated
	detected bool
}

type anomalyStats struct {
	SentEvents              int      `json:"sent_events"`
	SentAnomalies           int      `json:"sent_anomalies"`
	HTTPFailedEvents        int      `json:"http_failed_events"`
	HTTPFailedAnomalies     int      `json:"http_failed_anomalies"`
	InvalidResponses        int      `json:"invalid_responses"`
	InvalidAnomalyResponses int      `json:"invalid_anomaly_responses"`
	WarmupEvents            int      `json:"warmup_events"`
	WarmupAnomalies         int      `json:"warmup_anomalies"`
	EvaluatedEvents         int      `json:"evaluated_events"`
	ExpectedAnomalies       int      `json:"expected_anomalies"`
	DetectedAnomalies       int      `json:"detected_anomalies"`
	TP                      int      `json:"true_positive"`
	FP                      int      `json:"false_positive"`
	FN                      int      `json:"false_negative"`
	TN                      int      `json:"true_negative"`
	Recall                  *float64 `json:"recall"`
	Precision               *float64 `json:"precision"`
	FPR                     *float64 `json:"false_positive_rate"`
	Accuracy                *float64 `json:"accuracy"`
}

func (s *anomalyStats) add(o anomalyObservation) {
	s.SentEvents++
	if o.expected {
		s.SentAnomalies++
	}
	switch o.state {
	case "http_failed":
		s.HTTPFailedEvents++
		if o.expected {
			s.HTTPFailedAnomalies++
		}
	case "invalid_response":
		s.InvalidResponses++
		if o.expected {
			s.InvalidAnomalyResponses++
		}
	case "warmup":
		s.WarmupEvents++
		if o.expected {
			s.WarmupAnomalies++
		}
	case "evaluated":
		s.EvaluatedEvents++
		if o.expected {
			s.ExpectedAnomalies++
		}
		if o.detected {
			s.DetectedAnomalies++
		}
		switch {
		case o.expected && o.detected:
			s.TP++
		case o.expected:
			s.FN++
		case o.detected:
			s.FP++
		default:
			s.TN++
		}
	}
}

func ratioOrNull(n, d int) *float64 {
	if d == 0 {
		return nil
	}
	r := float64(n) / float64(d)
	return &r
}

func (s *anomalyStats) finish() {
	s.Recall = ratioOrNull(s.TP, s.TP+s.FN)
	s.Precision = ratioOrNull(s.TP, s.TP+s.FP)
	s.FPR = ratioOrNull(s.FP, s.FP+s.TN)
	s.Accuracy = ratioOrNull(s.TP+s.TN, s.EvaluatedEvents)
}

// Match the response to the specific POST, not the current state of another request.
func observeResponse(o *anomalyObservation, body []byte, sent telemetry) {
	var r struct {
		DeviceID     string    `json:"device_id"`
		Timestamp    time.Time `json:"timestamp"`
		BaselineSize *int      `json:"baseline_size"`
		Ready        *bool     `json:"ready"`
		Anomaly      *bool     `json:"anomaly"`
		CPU          struct {
			Actual  *float64 `json:"actual"`
			Anomaly *bool    `json:"anomaly"`
		} `json:"cpu"`
		RPS struct {
			Actual  *float64 `json:"actual"`
			Anomaly *bool    `json:"anomaly"`
		} `json:"rps"`
	}
	o.state = "invalid_response"
	if json.Unmarshal(body, &r) != nil || r.DeviceID != sent.DeviceID || !r.Timestamp.Equal(sent.Timestamp) ||
		r.BaselineSize == nil || r.Ready == nil || r.Anomaly == nil || r.CPU.Actual == nil || r.RPS.Actual == nil ||
		r.CPU.Anomaly == nil || r.RPS.Anomaly == nil || *r.CPU.Actual != sent.CPU || *r.RPS.Actual != sent.RPS ||
		*r.BaselineSize < 0 || *r.BaselineSize > 50 || *r.Ready != (*r.BaselineSize == 50) ||
		*r.Anomaly != (*r.CPU.Anomaly || *r.RPS.Anomaly) {
		return
	}
	if !*r.Ready {
		o.state = "warmup"
		return
	}
	o.state = "evaluated"
	o.detected = *r.Anomaly
}

func queueCapacity(rate, workers int) int {
	// At most 250 ms of offered load, or one worker batch for low rates.
	return max(workers, (rate+3)/4)
}

func expired(due, now time.Time) bool { return now.Sub(due) > maxDispatchDelay }

type task struct {
	index int
	at    time.Time
}
type report struct {
	Mode            string         `json:"mode"`
	TargetRPS       int            `json:"target_rps"`
	DurationSeconds float64        `json:"duration_seconds"`
	ElapsedSeconds  float64        `json:"elapsed_seconds"`
	Scheduled       int            `json:"scheduled"`
	Completed       int            `json:"completed"`
	Success         int            `json:"success"`
	Errors          int            `json:"errors"`
	Dropped         int            `json:"generator_dropped"`
	SuccessRPS      float64        `json:"success_rps"`
	SuccessRate     float64        `json:"success_rate"`
	MeanMS          float64        `json:"mean_ms"`
	P50MS           float64        `json:"p50_ms"`
	P95MS           float64        `json:"p95_ms"`
	P99MS           float64        `json:"p99_ms"`
	MeanDispatchMS  float64        `json:"mean_dispatch_delay_ms"`
	MaxDispatchMS   float64        `json:"max_dispatch_delay_ms"`
	P95TotalMS      float64        `json:"p95_scheduled_to_response_ms"`
	P99TotalMS      float64        `json:"p99_scheduled_to_response_ms"`
	StatusCounts    map[int]int    `json:"status_counts"`
	ErrorCounts     map[string]int `json:"error_counts"`
	Anomalies       *anomalyStats  `json:"anomaly_stats,omitempty"`
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	i := int(math.Ceil(p*float64(len(sorted)))) - 1
	if i < 0 {
		i = 0
	}
	if i >= len(sorted) {
		i = len(sorted) - 1
	}
	return sorted[i]
}
func finite(v float64) bool { return !math.IsNaN(v) && !math.IsInf(v, 0) }

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }
func run(args []string, output, errOutput io.Writer) int {
	flags := flag.NewFlagSet("loadtest", flag.ContinueOnError)
	flags.SetOutput(errOutput)
	base := flags.String("url", "http://localhost:8080", "base URL")
	mode := flags.String("mode", "post", "post or get")
	rate := flags.Int("rps", 1000, "offered requests/second")
	duration := flags.Duration("duration", 30*time.Second, "test duration")
	workers := flags.Int("workers", 100, "HTTP concurrency")
	devices := flags.Int("devices", 100, "number of virtual devices")
	prefix := flags.String("prefix", "load", "device ID prefix; GET must use pre-seeded IDs")
	collectAnomalies := flags.Bool("anomaly-stats", false, "score synthetic anomalies in POST responses")
	minRPS := flags.Float64("min-rps", 0, "minimum achieved successful RPS; 0 disables threshold")
	minSuccess := flags.Float64("min-success", .99, "minimum success rate including dropped generator tasks")
	maxP95 := flags.Float64("max-p95-ms", 0, "P95 ceiling; 0 disables threshold")
	if err := flags.Parse(args); err != nil {
		if err == flag.ErrHelp {
			return 0
		}
		return 2
	}
	u, err := url.Parse(*base)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || (*mode != "post" && *mode != "get") || *rate < 1 || *rate > 100000 || *duration < time.Second || *duration > time.Hour || *workers < 1 || *workers > 2000 || *devices < 1 || *devices > 100000 || !finite(*minSuccess) || !finite(*minRPS) || !finite(*maxP95) || *minSuccess < 0 || *minSuccess > 1 || *minRPS < 0 || *maxP95 < 0 || *prefix == "" || (*collectAnomalies && *mode != "post") {
		fmt.Fprintln(errOutput, "invalid load parameters")
		return 2
	}
	total := int(math.Round(duration.Seconds() * float64(*rate)))
	if total > 5_000_000 {
		fmt.Fprintln(errOutput, "max 5 million scheduled requests per run")
		return 2
	}
	endpoint := strings.TrimRight(*base, "/") + "/analyze"
	tr := &http.Transport{MaxIdleConns: *workers * 2, MaxIdleConnsPerHost: *workers, MaxConnsPerHost: *workers, IdleConnTimeout: 30 * time.Second}
	defer tr.CloseIdleConnections()
	client := &http.Client{Transport: tr, Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	// Prepare invariant request data before the measured interval.
	ids := make([]string, min(*devices, total))
	for i := range ids {
		id := fmt.Sprintf("%s-%04d", *prefix, i)
		if *mode == "get" {
			id = endpoint + "?device_id=" + url.QueryEscape(id)
		}
		ids[i] = id
	}
	jobs := make(chan task, queueCapacity(*rate, *workers))
	out := make(chan outcome, *workers*2)
	var wg sync.WaitGroup
	ctx, cancel := context.WithTimeout(context.Background(), *duration+15*time.Second)
	defer cancel()
	for w := 0; w < *workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range jobs {
				if expired(j.at, time.Now()) {
					out <- outcome{dropped: true}
					continue
				}
				id := ids[j.index%*devices]
				var req *http.Request
				var e error
				var sent telemetry
				if *mode == "post" {
					sent = payload(j, id, *devices)
					body, marshalErr := json.Marshal(sent)
					if marshalErr != nil {
						out <- outcome{err: marshalErr.Error(), dispatchMS: float64(time.Since(j.at)) / float64(time.Millisecond)}
						continue
					}
					req, e = http.NewRequestWithContext(ctx, "POST", endpoint, bytes.NewReader(body))
					if e == nil {
						req.Header.Set("Content-Type", "application/json")
					}
				} else {
					req, e = http.NewRequestWithContext(ctx, "GET", id, nil)
				}
				start := time.Now()
				if expired(j.at, start) {
					out <- outcome{dropped: true}
					continue
				}
				dispatchMS := float64(start.Sub(j.at)) / float64(time.Millisecond)
				if e != nil {
					out <- outcome{err: e.Error(), dispatchMS: dispatchMS}
					continue
				}
				var observation *anomalyObservation
				if *collectAnomalies {
					observation = &anomalyObservation{expected: sent.CPU == 90, state: "http_failed"}
				}
				resp, e := client.Do(req)
				if e != nil {
					out <- outcome{err: e.Error(), dispatchMS: dispatchMS, observation: observation}
					continue
				}
				var responseBody []byte
				if observation != nil && resp.StatusCode == http.StatusOK {
					responseBody, e = io.ReadAll(io.LimitReader(resp.Body, 65537))
				} else {
					_, e = io.Copy(io.Discard, resp.Body)
				}
				resp.Body.Close()
				end := time.Now()
				ms := float64(end.Sub(start)) / float64(time.Millisecond)
				totalMS := float64(end.Sub(j.at)) / float64(time.Millisecond)
				if observation != nil && e == nil && resp.StatusCode >= 200 && resp.StatusCode < 300 {
					if resp.StatusCode == http.StatusOK && len(responseBody) <= 65536 {
						observeResponse(observation, responseBody, sent)
					} else {
						observation.state = "invalid_response"
					}
				}
				if e != nil {
					out <- outcome{status: resp.StatusCode, ms: ms, dispatchMS: dispatchMS, totalMS: totalMS, err: e.Error(), observation: observation}
				} else {
					out <- outcome{status: resp.StatusCode, ms: ms, dispatchMS: dispatchMS, totalMS: totalMS, observation: observation}
				}
			}
		}()
	}
	r := report{Mode: *mode, TargetRPS: *rate, DurationSeconds: duration.Seconds(), Scheduled: total, StatusCounts: map[int]int{}, ErrorCounts: map[string]int{}}
	if *collectAnomalies {
		r.Anomalies = &anomalyStats{}
	}
	times := make([]float64, 0, min(total, 300000))
	totalTimes := make([]float64, 0, min(total, 300000))
	var sum, dispatchSum float64
	collected := make(chan struct{})
	go func() {
		defer close(collected)
		for o := range out {
			if o.dropped {
				r.Dropped++
				continue
			}
			r.Completed++
			if o.observation != nil {
				r.Anomalies.add(*o.observation)
			}
			dispatchSum += o.dispatchMS
			r.MaxDispatchMS = max(r.MaxDispatchMS, o.dispatchMS)
			if o.status != 0 {
				r.StatusCounts[o.status]++
			}
			if o.err != "" {
				r.ErrorCounts[o.err]++
			}
			if o.err == "" && o.status >= 200 && o.status < 300 {
				r.Success++
				times = append(times, o.ms)
				totalTimes = append(totalTimes, o.totalMS)
				sum += o.ms
			}
		}
	}()
	begin := time.Now()
	schedulerDropped := 0
	for i := 0; i < total; i++ {
		due := begin.Add(time.Duration(int64(i) * int64(time.Second) / int64(*rate)))
		if wait := time.Until(due); wait > 0 {
			time.Sleep(wait)
		}
		if expired(due, time.Now()) {
			schedulerDropped++
			continue
		}
		select {
		case jobs <- task{i, due}:
		default:
			schedulerDropped++
		}
	}
	if left := time.Until(begin.Add(*duration)); left > 0 {
		time.Sleep(left)
	}
	close(jobs)
	wg.Wait()
	close(out)
	<-collected
	r.Dropped += schedulerDropped
	r.ElapsedSeconds = time.Since(begin).Seconds()
	r.Errors = r.Completed - r.Success
	r.SuccessRPS = float64(r.Success) / r.ElapsedSeconds
	r.SuccessRate = float64(r.Success) / float64(r.Scheduled)
	if r.Completed > 0 {
		r.MeanDispatchMS = dispatchSum / float64(r.Completed)
	}
	if len(times) > 0 {
		sort.Float64s(times)
		r.MeanMS = sum / float64(len(times))
		r.P50MS = percentile(times, .5)
		r.P95MS = percentile(times, .95)
		r.P99MS = percentile(times, .99)
		sort.Float64s(totalTimes)
		r.P95TotalMS = percentile(totalTimes, .95)
		r.P99TotalMS = percentile(totalTimes, .99)
	}
	if r.Anomalies != nil {
		r.Anomalies.finish()
	}
	enc := json.NewEncoder(output)
	enc.SetIndent("", "  ")
	if e := enc.Encode(r); e != nil {
		return 2
	}
	if (r.Anomalies != nil && r.Anomalies.InvalidResponses > 0) || r.SuccessRPS < *minRPS || r.SuccessRate < *minSuccess || (*maxP95 > 0 && r.P95MS >= *maxP95) {
		return 1
	}
	return 0
}
