// Package quality evaluates analytics on reproducible, independently labelled streams.
package quality

import (
	"fmt"
	"github.com/vkuryndin/metricflow/internal/analytics"
	"math"
	"math/rand"
	"time"
)

type Report struct {
	Scenario       string  `json:"scenario"`
	Seed           int64   `json:"seed"`
	Events         int     `json:"events"`
	Evaluated      int     `json:"evaluated"`
	TP             int     `json:"true_positive"`
	TN             int     `json:"true_negative"`
	FP             int     `json:"false_positive"`
	FN             int     `json:"false_negative"`
	Accuracy       float64 `json:"accuracy"`
	Precision      float64 `json:"precision"`
	Recall         float64 `json:"recall"`
	F1             float64 `json:"f1"`
	FPR            float64 `json:"false_positive_rate"`
	PredictionCPU  float64 `json:"prediction_accuracy_cpu"`
	PredictionRPS  float64 `json:"prediction_accuracy_rps"`
	PredictionBoth float64 `json:"prediction_accuracy_both"`
	MAECPU         float64 `json:"mae_cpu"`
	MAERPS         float64 `json:"mae_rps"`
	Passed         bool    `json:"passed"`
}

func ratio(a, b int) float64 {
	if b == 0 {
		return 0
	}
	return float64(a) / float64(b)
}
func near(pred, actual float64) bool {
	return math.Abs(pred-actual) <= .1*math.Max(math.Abs(actual), 1e-9)
}

// The data generator never reads the detector's output when assigning labels.
// Three scenarios, multiple fixed seeds; inject both high and low anomalies.
// 50 warmup events are excluded from scores; all later events are evaluated,
// including anomalies in forecast error and subsequent baseline contamination.
func Evaluate(name string, seed int64, n int) (Report, error) {
	if n < 500 {
		return Report{}, fmt.Errorf("at least 500 events required")
	}
	rng := rand.New(rand.NewSource(seed))
	out := Report{Scenario: name, Seed: seed, Events: n}
	var s analytics.State
	var previous analytics.Result
	var cpuOK, rpsOK, both int
	for i := 0; i < n; i++ {
		baselineCPU, baselineRPS := 45.0, 1000.0
		switch name {
		case "steady":
		case "trend":
			baselineCPU += float64(i) * .002
			baselineRPS += float64(i) * .04
		case "seasonal":
			baselineCPU += 2 * math.Sin(float64(i)/180)
			baselineRPS += 45 * math.Sin(float64(i)/180)
		default:
			return Report{}, fmt.Errorf("unknown scenario %q", name)
		}
		cpu := baselineCPU + rng.NormFloat64()*1.4
		rps := baselineRPS + rng.NormFloat64()*28
		truth := i >= 50 && i%113 == 57 // roughly 0.9%; explicit labels independent of z-score
		if truth {
			switch (i / 113) % 4 {
			case 0:
				cpu = 90
			case 1:
				rps = 100
			case 2:
				cpu = 5
			case 3:
				rps = 2500
			}
		}
		s.Append(analytics.Event{DeviceID: "synthetic", Timestamp: time.Unix(int64(1700000000+i), 0), CPU: cpu, RPS: rps})
		r, err := s.Latest("synthetic")
		if err != nil {
			return out, err
		}
		if r.Ready {
			out.Evaluated++
			switch {
			case truth && r.Anomaly:
				out.TP++
			case truth:
				out.FN++
			case r.Anomaly:
				out.FP++
			default:
				out.TN++
			}
			c, rr := near(previous.CPU.ForecastNext, cpu), near(previous.RPS.ForecastNext, rps)
			if c {
				cpuOK++
			}
			if rr {
				rpsOK++
			}
			if c && rr {
				both++
			}
			out.MAECPU += math.Abs(previous.CPU.ForecastNext - cpu)
			out.MAERPS += math.Abs(previous.RPS.ForecastNext - rps)
		}
		previous = r
	}
	out.Accuracy = ratio(out.TP+out.TN, out.Evaluated)
	out.Precision = ratio(out.TP, out.TP+out.FP)
	out.Recall = ratio(out.TP, out.TP+out.FN)
	out.F1 = ratio(2*out.TP, 2*out.TP+out.FP+out.FN)
	out.FPR = ratio(out.FP, out.FP+out.TN)
	out.PredictionCPU = ratio(cpuOK, out.Evaluated)
	out.PredictionRPS = ratio(rpsOK, out.Evaluated)
	out.PredictionBoth = ratio(both, out.Evaluated)
	out.MAECPU /= float64(out.Evaluated)
	out.MAERPS /= float64(out.Evaluated)
	// Require actual anomaly recall as well; accuracy alone is misleading on rare events.
	out.Passed = out.Accuracy > .7 && out.Recall > .7 && out.FPR < .1 && out.PredictionCPU > .7 && out.PredictionRPS > .7 && out.PredictionBoth > .7
	return out, nil
}
func Suite() ([]Report, error) {
	var out []Report
	for _, name := range []string{"steady", "trend", "seasonal"} {
		for _, seed := range []int64{42, 123, 2026} {
			r, e := Evaluate(name, seed, 5000)
			if e != nil {
				return nil, e
			}
			out = append(out, r)
		}
	}
	return out, nil
}
