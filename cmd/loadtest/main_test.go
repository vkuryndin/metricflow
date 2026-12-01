package main

import (
	"bytes"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestPercentile(t *testing.T) {
	a := []float64{1, 2, 3, 4, 5}
	for _, c := range []struct{ p, w float64 }{{0, 1}, {.5, 3}, {.95, 5}, {1, 5}} {
		if g := percentile(a, c.p); g != c.w {
			t.Fatal(g, c)
		}
	}
	if percentile(nil, .95) != 0 {
		t.Fatal("empty")
	}
}

func TestControlledLoad(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/analyze" {
			w.WriteHeader(404)
			return
		}
		if r.Method == "POST" {
			var v map[string]any
			if err := json.NewDecoder(r.Body).Decode(&v); err != nil || v["device_id"] == nil {
				w.WriteHeader(400)
				return
			}
			w.WriteHeader(200)
			return
		}
		if r.Method == "GET" && r.URL.Query().Get("device_id") != "" {
			w.WriteHeader(503)
			return
		}
		w.WriteHeader(400)
	}))
	defer srv.Close()
	for _, tc := range []struct {
		mode    string
		want    int
		success int
	}{{"post", 0, 20}, {"get", 1, 0}} {
		t.Run(tc.mode, func(t *testing.T) {
			var out, errOut bytes.Buffer
			code := run([]string{"-url", srv.URL, "-mode", tc.mode, "-rps", "20", "-duration", "1s", "-workers", "4", "-devices", "4"}, &out, &errOut)
			if code != tc.want {
				t.Fatalf("code=%d want=%d: %s %s", code, tc.want, out.String(), errOut.String())
			}
			var r report
			if err := json.Unmarshal(out.Bytes(), &r); err != nil || r.Scheduled != 20 || r.Success != tc.success || r.Dropped != 0 || r.Completed != r.Scheduled || r.Errors != r.Completed-r.Success || r.P95TotalMS < r.P95MS || r.P99TotalMS < r.P99MS || r.MaxDispatchMS > float64(maxDispatchDelay)/float64(time.Millisecond) {
				t.Fatal(r, err)
			}
		})
	}
	var out, errOut bytes.Buffer
	if code := run([]string{"-rps", "0"}, &out, &errOut); code != 2 {
		t.Fatal(code)
	}
	for _, option := range []string{"-min-rps", "-min-success", "-max-p95-ms"} {
		for _, value := range []string{"NaN", "+Inf", "-Inf"} {
			if code := run([]string{option, value}, &out, &errOut); code != 2 {
				t.Fatalf("%s %s: code=%d, want 2", option, value, code)
			}
		}
	}
}

func TestPayloadCompatibility(t *testing.T) {
	at := time.Date(2026, 11, 30, 10, 0, 0, 123456789, time.FixedZone("test", 4*3600))
	for _, index := range []int{0, 1, 57 * 100, 58*100 + 5} {
		j := task{index, at}
		got, err := json.Marshal(payload(j, "load-0000", 100))
		if err != nil {
			t.Fatal(err)
		}
		var actual map[string]any
		if err := json.Unmarshal(got, &actual); err != nil {
			t.Fatal(err)
		}
		cpu := 45 + 2*math.Sin(float64(index)/50)
		if (index/100)%113 == 57 {
			cpu = 90
		}
		if len(actual) != 4 || actual["device_id"] != "load-0000" || actual["timestamp"] != at.UTC().Format(time.RFC3339Nano) || actual["cpu"] != cpu || actual["rps"] != 1000+30*math.Sin(float64(index)/50) {
			t.Fatalf("unexpected payload: %s", got)
		}
	}
}

func TestDispatchBudget(t *testing.T) {
	now := time.Now()
	if expired(now, now) || expired(now, now.Add(maxDispatchDelay)) || !expired(now, now.Add(maxDispatchDelay+time.Nanosecond)) {
		t.Fatal("dispatch budget boundary")
	}
	for _, tc := range []struct{ rate, workers, want int }{{1, 100, 100}, {1000, 100, 250}, {100000, 2000, 25000}, {1001, 2, 251}} {
		if got := queueCapacity(tc.rate, tc.workers); got != tc.want {
			t.Fatalf("queue capacity: %d != %d", got, tc.want)
		}
	}
}

func TestOverloadAccounting(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(100 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	var out, errOut bytes.Buffer
	code := run([]string{"-url", srv.URL, "-rps", "200", "-duration", "1s", "-workers", "1", "-devices", "1"}, &out, &errOut)
	var r report
	if err := json.Unmarshal(out.Bytes(), &r); err != nil {
		t.Fatal(err, errOut.String())
	}
	if code != 1 || r.Scheduled != 200 || r.Dropped == 0 || r.Completed+r.Dropped != r.Scheduled || r.Completed != r.Success || r.Errors != 0 || r.StatusCounts[200] != r.Success || r.Success == 0 {
		t.Fatalf("overload accounting: code=%d report=%+v", code, r)
	}
	if r.MaxDispatchMS > float64(maxDispatchDelay)/float64(time.Millisecond) || r.P95TotalMS < r.P95MS || r.P99TotalMS < r.P99MS {
		t.Fatalf("invalid delays: %+v", r)
	}
}

func BenchmarkPayload(b *testing.B) {
	j := task{123, time.Now()}
	id := "load-0000"
	b.Run("map", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			cpu := 45 + 2*math.Sin(float64(j.index)/50)
			rps := 1000 + 30*math.Sin(float64(j.index)/50)
			if (j.index/100)%113 == 57 {
				cpu = 90
			}
			if _, err := json.Marshal(map[string]any{"device_id": id, "timestamp": j.at.UTC().Format(time.RFC3339Nano), "cpu": cpu, "rps": rps}); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("struct", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := json.Marshal(payload(j, id, 100)); err != nil {
				b.Fatal(err)
			}
		}
	})
}
