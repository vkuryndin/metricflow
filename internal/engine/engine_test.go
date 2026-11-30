package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/vkuryndin/metricflow/internal/analytics"
	"github.com/vkuryndin/metricflow/internal/engine"
	"github.com/vkuryndin/metricflow/internal/teststore"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func opts(cache bool) engine.Options {
	return engine.Options{Workers: 8, Queue: 256, CASRetries: 128, CacheEnabled: cache, CacheTTL: time.Minute}
}
func ev(id string, cpu float64) analytics.Event {
	return analytics.Event{DeviceID: id, Timestamp: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), CPU: cpu, RPS: 1000}
}
func result(t *testing.T, b []byte, e error) analytics.Result {
	t.Helper()
	if e != nil {
		t.Fatal(e)
	}
	var r analytics.Result
	if e = json.Unmarshal(b, &r); e != nil {
		t.Fatal(e)
	}
	return r
}
func submit(t *testing.T, e *engine.Engine, v analytics.Event) analytics.Result {
	t.Helper()
	b, err := e.Submit(context.Background(), v)
	return result(t, b, err)
}
func latest(t *testing.T, e *engine.Engine, id string) analytics.Result {
	t.Helper()
	b, err := e.Latest(context.Background(), id)
	return result(t, b, err)
}

type observer struct{ processed, hit, miss, conflict, rejected atomic.Int64 }

func (o *observer) Processed(analytics.Result) { o.processed.Add(1) }
func (o *observer) CacheLookup(hit bool) {
	if hit {
		o.hit.Add(1)
	} else {
		o.miss.Add(1)
	}
}
func (o *observer) Conflict() { o.conflict.Add(1) }
func (o *observer) Rejected() { o.rejected.Add(1) }
func TestFlowIsolationAndCache(t *testing.T) {
	s := teststore.New()
	o := &observer{}
	e := engine.New(s, o, opts(true))
	defer e.Close()
	for i := 0; i < 50; i++ {
		submit(t, e, ev("a", 40))
	}
	r := submit(t, e, ev("a", 90))
	if !r.Ready || !r.Anomaly || r.Sequence != 51 {
		t.Fatal(r)
	}
	b := submit(t, e, ev("b", 20))
	if b.Ready || b.Sequence != 1 {
		t.Fatal(b)
	}
	r = latest(t, e, "a")
	if r.Sequence != 51 || !r.Anomaly || o.hit.Load() != 1 || o.processed.Load() != 52 {
		t.Fatal(r)
	}
	if _, err := e.Latest(context.Background(), "missing"); !errors.Is(err, engine.ErrNotFound) {
		t.Fatal(err)
	}
	if o.miss.Load() != 1 {
		t.Fatal(o.miss.Load())
	}
}
func TestCacheDisabledAndFallback(t *testing.T) {
	s := teststore.New()
	o := &observer{}
	e := engine.New(s, o, opts(false))
	defer e.Close()
	a := submit(t, e, ev("a", 35))
	if b, err := s.GetCache(context.Background(), "a"); err != nil || len(b) != 0 {
		t.Fatal(b, err)
	}
	b := latest(t, e, "a")
	if a.Sequence != b.Sequence || a.CPU.Actual != b.CPU.Actual || o.hit.Load() != 0 || o.miss.Load() != 0 {
		t.Fatal(a, b)
	}
	cached := engine.New(s, o, opts(true))
	defer cached.Close()
	if r := latest(t, cached, "a"); r.Sequence != a.Sequence || o.miss.Load() != 1 {
		t.Fatal(r)
	}
}
func TestCacheExpiry(t *testing.T) {
	s := teststore.New()
	o := &observer{}
	cfg := opts(true)
	cfg.CacheTTL = time.Millisecond
	e := engine.New(s, o, cfg)
	defer e.Close()
	submit(t, e, ev("a", 30))
	deadline := time.Now().Add(time.Second)
	for {
		b, _ := s.GetCache(context.Background(), "a")
		if len(b) == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("TTL")
		}
		time.Sleep(time.Millisecond)
	}
	if r := latest(t, e, "a"); r.Sequence != 1 || o.miss.Load() != 1 {
		t.Fatal(r)
	}
}
func TestConcurrentInstances(t *testing.T) {
	s := teststore.New()
	o := &observer{}
	a, b := engine.New(s, o, opts(true)), engine.New(s, o, opts(true))
	defer a.Close()
	defer b.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	const n = 160
	seq := make(chan uint64, n)
	errs := make(chan error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			e := a
			if i%2 == 1 {
				e = b
			}
			data, err := e.Submit(ctx, ev("same", float64(i%100)))
			if err != nil {
				errs <- err
				return
			}
			var r analytics.Result
			if err = json.Unmarshal(data, &r); err != nil {
				errs <- err
				return
			}
			seq <- r.Sequence
		}(i)
	}
	wg.Wait()
	close(errs)
	close(seq)
	for err := range errs {
		t.Error(err)
	}
	seen := map[uint64]bool{}
	for v := range seq {
		if seen[v] {
			t.Errorf("duplicate %d", v)
		}
		seen[v] = true
	}
	if len(seen) != n {
		t.Fatalf("commits=%d", len(seen))
	}
	if r := latest(t, b, "same"); r.Sequence != n || r.WindowSize != 50 || o.processed.Load() != n {
		t.Fatal(r)
	}
}

type badStore struct {
	*teststore.Store
	mode string
}

func (s badStore) GetState(ctx context.Context, id string) ([]byte, error) {
	switch s.mode {
	case "read":
		return nil, errors.New("connection refused")
	case "corrupt":
		return []byte("oops"), nil
	case "block":
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return s.Store.GetState(ctx, id)
}
func (s badStore) CompareAndSet(ctx context.Context, id string, old, st, ca []byte, ttl time.Duration) (bool, []byte, error) {
	if s.mode == "write" {
		return false, nil, errors.New("write timeout")
	}
	if s.mode == "conflict" {
		return false, nil, nil
	}
	return s.Store.CompareAndSet(ctx, id, old, st, ca, ttl)
}
func (s badStore) Ping(context.Context) error { return errors.New("unavailable") }
func TestFailures(t *testing.T) {
	for _, mode := range []string{"read", "corrupt", "write", "conflict", "block"} {
		t.Run(mode, func(t *testing.T) {
			cfg := opts(true)
			cfg.CASRetries = 2
			o := &observer{}
			e := engine.New(badStore{teststore.New(), mode}, o, cfg)
			defer e.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
			defer cancel()
			_, err := e.Submit(ctx, ev("a", 25))
			want := engine.ErrStorage
			if mode == "conflict" {
				want = engine.ErrConflict
			}
			if mode == "block" {
				want = context.DeadlineExceeded
			}
			if !errors.Is(err, want) || o.processed.Load() != 0 {
				t.Fatalf("got %v want %v", err, want)
			}
			if !errors.Is(e.Ready(context.Background()), engine.ErrStorage) {
				t.Fatal("readiness")
			}
		})
	}
}
func TestInvalidAndClosed(t *testing.T) {
	e := engine.New(teststore.New(), nil, opts(false))
	v := ev("bad id", 40)
	if _, err := e.Submit(context.Background(), v); !errors.Is(err, engine.ErrInvalid) {
		t.Fatal(err)
	}
	if _, err := e.Latest(context.Background(), "bad id"); !errors.Is(err, engine.ErrInvalid) {
		t.Fatal(err)
	}
	e.Close()
	e.Close()
	if _, err := e.Submit(context.Background(), ev("a", 40)); !errors.Is(err, engine.ErrClosed) {
		t.Fatal(err)
	}
	if !errors.Is(e.Ready(context.Background()), engine.ErrClosed) {
		t.Fatal("readiness")
	}
}
func TestValidIDAndEvent(t *testing.T) {
	for _, id := range []string{"a", "iot-001", "A_1.2"} {
		if !engine.ValidID(id) {
			t.Fatal(id)
		}
	}
	for _, id := range []string{"", "abc:def", "é", "a b", "{bad}", fmt.Sprintf("%065d", 0)} {
		if engine.ValidID(id) {
			t.Fatal(id)
		}
	}
	v := ev("a", 100)
	if !engine.ValidEvent(v) {
		t.Fatal(v)
	}
	v.Timestamp = time.Date(2500, 1, 1, 0, 0, 0, 0, time.UTC)
	if engine.ValidEvent(v) {
		t.Fatal(v)
	}
}

type blockingStore struct {
	*teststore.Store
	started chan struct{}
}

func (s blockingStore) GetState(ctx context.Context, id string) ([]byte, error) {
	select {
	case s.started <- struct{}{}:
	default:
	}
	<-ctx.Done()
	return nil, ctx.Err()
}
func TestQueueBackpressure(t *testing.T) {
	cfg := opts(false)
	cfg.Workers = 1
	cfg.Queue = 1
	o := &observer{}
	s := blockingStore{teststore.New(), make(chan struct{}, 1)}
	e := engine.New(s, o, cfg)
	defer e.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{}, 2)
	go func() { _, _ = e.Submit(ctx, ev("a", 1)); done <- struct{}{} }()
	select {
	case <-s.started:
	case <-time.After(time.Second):
		t.Fatal("worker not started")
	}
	go func() { _, _ = e.Submit(ctx, ev("b", 2)); done <- struct{}{} }()
	deadline := time.Now().Add(time.Second)
	for e.QueueLength() != 1 {
		if time.Now().After(deadline) {
			t.Fatal("queue not filled")
		}
		time.Sleep(time.Millisecond)
	}
	if _, err := e.Submit(ctx, ev("c", 3)); !errors.Is(err, engine.ErrBusy) {
		t.Fatal(err)
	}
	if o.rejected.Load() != 1 {
		t.Fatal("missing metric")
	}
	cancel()
	<-done
	<-done
}
