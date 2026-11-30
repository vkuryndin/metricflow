// Package analytics implements deterministic streaming statistics without ML dependencies.
package analytics

import (
	"encoding/binary"
	"errors"
	"math"
	"time"
)

const Window = 50
const Capacity = Window + 1 // retain previous 50 + latest to reconstruct the latest result
const Threshold = 2.0
const MaxRPS = 1e9

var ErrCorrupt = errors.New("invalid stored analytics state")

type Event struct {
	DeviceID  string    `json:"device_id"`
	Timestamp time.Time `json:"timestamp"`
	CPU       float64   `json:"cpu"`
	RPS       float64   `json:"rps"`
}

type Point struct{ CPU, RPS float64 }

// State is a bounded ring; sequence defines ingestion order, not device clock order.
// Only the timestamp of the latest accepted event is needed by this service.
type State struct {
	Points    [Capacity]Point
	Count     int
	Next      int
	Sequence  uint64
	Timestamp time.Time
}

func (s *State) Append(e Event) {
	s.Points[s.Next] = Point{e.CPU, e.RPS}
	s.Next = (s.Next + 1) % Capacity
	if s.Count < Capacity {
		s.Count++
	}
	s.Sequence++
	s.Timestamp = e.Timestamp.UTC()
}

func (s *State) at(i int) Point { return s.Points[(s.Next-s.Count+i+Capacity)%Capacity] }

type Signal struct {
	Actual         float64  `json:"actual"`
	RollingAverage float64  `json:"rolling_average"`
	ForecastNext   float64  `json:"forecast_next"`
	BaselineMean   *float64 `json:"baseline_mean"`
	StdDev         *float64 `json:"stddev"`
	ZScore         *float64 `json:"z_score"`
	Anomaly        bool     `json:"anomaly"`
}

type Result struct {
	DeviceID     string    `json:"device_id"`
	Timestamp    time.Time `json:"timestamp"`
	Sequence     uint64    `json:"sequence"`
	WindowSize   int       `json:"window_size"`
	BaselineSize int       `json:"baseline_size"`
	Ready        bool      `json:"ready"`
	CPU          Signal    `json:"cpu"`
	RPS          Signal    `json:"rps"`
	Anomaly      bool      `json:"anomaly"`
}

// Running moments via Welford: stable for large values with very small variance.
type moments struct {
	n        int
	mean, m2 float64
}

func (m *moments) add(x float64) {
	m.n++
	d := x - m.mean
	m.mean += d / float64(m.n)
	m.m2 += d * (x - m.mean)
}

type signalStats struct{ mean, sd, z float64 }

func signal(x, rolling float64, m moments, stats *signalStats) Signal {
	r := Signal{Actual: x, RollingAverage: rolling, ForecastNext: rolling}
	if stats == nil {
		return r
	}
	sd := math.Sqrt(math.Max(0, m.m2/float64(m.n))) // population standard deviation
	*stats = signalStats{mean: m.mean, sd: sd}
	r.BaselineMean = &stats.mean
	r.StdDev = &stats.sd
	if sd == 0 {
		// Undefined z-score; a departure from a constant baseline is anomalous.
		if x != m.mean {
			r.Anomaly = true
		} else {
			r.ZScore = &stats.z
		}
		return r
	}
	z := (x - m.mean) / sd
	if !math.IsInf(z, 0) && !math.IsNaN(z) {
		stats.z = z
		r.ZScore = &stats.z
	}
	r.Anomaly = math.Abs(z) > Threshold
	return r
}

// Latest computes the forecast from the latest <=50 values and evaluates the
// latest point against the preceding 50, excluding the point under evaluation.
// A bounded O(50) Welford pass is deliberately used for numerical stability.
func (s *State) Latest(id string) (Result, error) {
	if s.Count == 0 {
		return Result{}, ErrCorrupt
	}
	latest := s.at(s.Count - 1)
	var cpu, rps moments
	// Traverse in chronological order without a modulo on each iteration.
	idx := (s.Next - s.Count + Capacity) % Capacity
	for i := 0; i < s.Count-1; i++ {
		p := s.Points[idx]
		cpu.add(p.CPU)
		rps.add(p.RPS)
		idx++
		if idx == Capacity {
			idx = 0
		}
	}
	n := s.Count
	cm, rm := cpu.mean, rps.mean
	if n > Window {
		oldest := s.at(0)
		cm += (latest.CPU - oldest.CPU) / Window
		rm += (latest.RPS - oldest.RPS) / Window
		n = Window
	} else {
		cm += (latest.CPU - cm) / float64(n)
		rm += (latest.RPS - rm) / float64(n)
	}
	ready := cpu.n == Window
	var cpuStats, rpsStats *signalStats
	if ready {
		// One allocation for both signals; each returned Result owns its statistics.
		stats := new([2]signalStats)
		cpuStats, rpsStats = &stats[0], &stats[1]
	}
	c, r := signal(latest.CPU, cm, cpu, cpuStats), signal(latest.RPS, rm, rps, rpsStats)
	return Result{DeviceID: id, Timestamp: s.Timestamp, Sequence: s.Sequence, WindowSize: n, BaselineSize: cpu.n, Ready: ready, CPU: c, RPS: r, Anomaly: c.Anomaly || r.Anomaly}, nil
}

// Encode is a compact, versioned Redis representation, max 835 bytes.
// Header: version, count, next, sequence uint64, timestamp int64 nanoseconds.
func (s *State) Encode() []byte {
	return s.EncodeInto(nil)
}

// MaxEncodedSize bounds the version-1 representation of a complete ring.
const MaxEncodedSize = 19 + 16*Capacity

// EncodeInto overwrites dst and reuses its capacity when possible. The caller
// owns the returned slice and must not reuse it while another operation reads it.
func (s *State) EncodeInto(dst []byte) []byte {
	n := 19 + 16*s.Count
	var b []byte
	if cap(dst) < n {
		b = make([]byte, n)
	} else {
		b = dst[:n]
	}
	b[0] = 1
	b[1] = byte(s.Count)
	b[2] = byte(s.Next)
	binary.LittleEndian.PutUint64(b[3:11], s.Sequence)
	binary.LittleEndian.PutUint64(b[11:19], uint64(s.Timestamp.UnixNano()))
	for i := 0; i < s.Count; i++ {
		p := s.Points[i]
		o := 19 + 16*i
		binary.LittleEndian.PutUint64(b[o:o+8], math.Float64bits(p.CPU))
		binary.LittleEndian.PutUint64(b[o+8:o+16], math.Float64bits(p.RPS))
	}
	return b
}

func Decode(b []byte) (State, error) {
	var s State
	if len(b) == 0 {
		return s, nil
	}
	if len(b) < 19 || b[0] != 1 {
		return s, ErrCorrupt
	}
	s.Count = int(b[1])
	s.Next = int(b[2])
	s.Sequence = binary.LittleEndian.Uint64(b[3:11])
	s.Timestamp = time.Unix(0, int64(binary.LittleEndian.Uint64(b[11:19]))).UTC()
	if s.Count < 1 || s.Count > Capacity || s.Next >= Capacity || len(b) != 19+16*s.Count || s.Sequence < uint64(s.Count) || s.Next != int(s.Sequence%Capacity) || (s.Count < Capacity && s.Sequence != uint64(s.Count)) {
		return State{}, ErrCorrupt
	}
	for i := 0; i < s.Count; i++ {
		o := 19 + 16*i
		p := Point{math.Float64frombits(binary.LittleEndian.Uint64(b[o : o+8])), math.Float64frombits(binary.LittleEndian.Uint64(b[o+8 : o+16]))}
		if !ValidPoint(p.CPU, p.RPS) {
			return State{}, ErrCorrupt
		}
		s.Points[i] = p
	}
	return s, nil
}

func ValidPoint(cpu, rps float64) bool {
	return !math.IsNaN(cpu) && !math.IsNaN(rps) && cpu >= 0 && cpu <= 100 && rps >= 0 && rps <= MaxRPS
}
