package analytics

import (
	"math"
	"testing"
	"time"
)

func event(cpu, rps float64) Event {
	return Event{DeviceID: "iot-1", Timestamp: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), CPU: cpu, RPS: rps}
}
func closeTo(t *testing.T, got, want float64) {
	t.Helper()
	if math.Abs(got-want) > 1e-8*math.Max(1, math.Abs(want)) {
		t.Fatalf("got %v, want %v", got, want)
	}
}
func TestWindowAndWrap(t *testing.T) {
	var s State
	for i := 1; i <= 120; i++ {
		s.Append(event(float64(i%100), float64(i)))
		r, e := s.Latest("iot-1")
		if e != nil {
			t.Fatal(e)
		}
		if r.Sequence != uint64(i) || r.WindowSize != min(i, 50) || r.Ready != (i > 50) || r.BaselineSize != min(i-1, 50) {
			t.Fatalf("step %d: %+v", i, r)
		}
		n := min(i, 50)
		closeTo(t, r.RPS.RollingAverage, float64(i)-float64(n-1)/2)
		closeTo(t, r.RPS.ForecastNext, r.RPS.RollingAverage)
	}
}
func TestBaselineExcludesCurrent(t *testing.T) {
	var s State
	for i := 0; i < 50; i++ {
		s.Append(event(float64(49+i%2*2), float64(900+i%2*200)))
	}
	s.Append(event(90, 1000))
	r, _ := s.Latest("iot-1")
	closeTo(t, *r.CPU.BaselineMean, 50)
	closeTo(t, *r.CPU.StdDev, 1)
	closeTo(t, *r.CPU.ZScore, 40)
	closeTo(t, r.CPU.RollingAverage, 50.82)
	if !r.Anomaly || !r.CPU.Anomaly || r.RPS.Anomaly {
		t.Fatalf("bad result %+v", r)
	}
}
func TestThresholdStrict(t *testing.T) {
	for _, c := range []struct {
		value   float64
		anomaly bool
	}{{52, false}, {48, false}, {52.001, true}, {47.999, true}} {
		t.Run(fmtName(c.value), func(t *testing.T) {
			var s State
			for i := 0; i < 50; i++ {
				s.Append(event(float64(49+i%2*2), 100))
			}
			s.Append(event(c.value, 100))
			r, _ := s.Latest("a")
			if r.CPU.Anomaly != c.anomaly {
				t.Fatalf("z=%v anomaly=%v", *r.CPU.ZScore, r.CPU.Anomaly)
			}
		})
	}
}
func fmtName(v float64) string {
	if v < 48 {
		return "below"
	}
	if v == 48 {
		return "minus2"
	}
	if v == 52 {
		return "plus2"
	}
	return "above"
}
func TestZeroVariance(t *testing.T) {
	var s State
	for i := 0; i < 50; i++ {
		s.Append(event(40, 1000))
	}
	s.Append(event(40, 1000))
	r, _ := s.Latest("a")
	if r.Anomaly || r.CPU.ZScore == nil || *r.CPU.ZScore != 0 {
		t.Fatal(r)
	}
	s.Append(event(39, 1000))
	r, _ = s.Latest("a")
	if !r.CPU.Anomaly || r.CPU.ZScore != nil {
		t.Fatal(r)
	}
}
func TestWarmupAndEmpty(t *testing.T) {
	var s State
	if _, e := s.Latest("a"); e == nil {
		t.Fatal("empty")
	}
	s.Append(event(99, 0))
	r, _ := s.Latest("a")
	if r.Ready || r.Anomaly || r.CPU.StdDev != nil || r.CPU.BaselineMean != nil || r.CPU.ZScore != nil || r.CPU.RollingAverage != 99 {
		t.Fatal(r)
	}
}
func TestCodec(t *testing.T) {
	var s State
	empty, e := Decode(nil)
	if e != nil || empty.Count != 0 {
		t.Fatal(e)
	}
	for i := 0; i < 170; i++ {
		s.Append(event(float64(i%100), float64(i)*1.25))
		b := s.Encode()
		out, e := Decode(b)
		if e != nil || out != s {
			t.Fatalf("step %d: %v", i, e)
		}
		if len(b) > 835 {
			t.Fatal(len(b))
		}
	}
}
func TestCorrupt(t *testing.T) {
	var s State
	s.Append(event(1, 2))
	good := s.Encode()
	for _, mut := range []func([]byte) []byte{func(b []byte) []byte { return b[:2] }, func(b []byte) []byte { b[0] = 2; return b }, func(b []byte) []byte { b[1] = 0; return b }, func(b []byte) []byte { b[1] = 52; return b }, func(b []byte) []byte { b[2] = 99; return b }, func(b []byte) []byte { b[3] = 0; return b }, func(b []byte) []byte { b[19+6] = 0xf8; b[19+7] = 0x7f; return b }, func(b []byte) []byte { return append(b, 1) }} {
		if _, e := Decode(mut(append([]byte(nil), good...))); e == nil {
			t.Fatal("corrupt accepted")
		}
	}
}
func TestValidPoint(t *testing.T) {
	for _, c := range []struct {
		cpu, rps float64
		ok       bool
	}{{0, 0, true}, {100, MaxRPS, true}, {-1, 1, false}, {101, 1, false}, {1, -1, false}, {1, MaxRPS + 1, false}, {math.NaN(), 0, false}, {0, math.Inf(1), false}} {
		if ValidPoint(c.cpu, c.rps) != c.ok {
			t.Fatal(c)
		}
	}
}
func TestNumericalStability(t *testing.T) {
	var s State
	for i := 0; i < 50; i++ {
		s.Append(event(10, 999999000+float64(i%2)*.001))
	}
	s.Append(event(10, 999999000.01))
	r, _ := s.Latest("a")
	if !r.RPS.Anomaly || *r.RPS.StdDev <= 0 || math.IsNaN(*r.RPS.ZScore) {
		t.Fatal(r)
	}
}
func FuzzDecode(f *testing.F) {
	var s State
	s.Append(event(1, 2))
	f.Add(s.Encode())
	f.Add([]byte("bad"))
	f.Fuzz(func(t *testing.T, b []byte) {
		s, e := Decode(b)
		if e == nil && s.Count > 0 {
			if _, e := s.Latest("a"); e != nil {
				t.Fatal(e)
			}
		}
	})
}
