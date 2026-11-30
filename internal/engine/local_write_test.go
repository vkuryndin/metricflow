package engine_test

import (
	"context"
	"encoding/json"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vkuryndin/metricflow/internal/analytics"
	"github.com/vkuryndin/metricflow/internal/engine"
	"github.com/vkuryndin/metricflow/internal/teststore"
)

type countedStore struct {
	*teststore.Store
	reads, writes atomic.Int64
}

func (s *countedStore) GetState(ctx context.Context, id string) ([]byte, error) {
	s.reads.Add(1)
	return s.Store.GetState(ctx, id)
}
func (s *countedStore) CompareAndSet(ctx context.Context, id string, old, st, cache []byte, ttl time.Duration) (bool, []byte, error) {
	s.writes.Add(1)
	return s.Store.CompareAndSet(ctx, id, old, st, cache, ttl)
}
func TestLocalHotDeviceSingleAttempt(t *testing.T) {
	s := &countedStore{Store: teststore.New()}
	o := &observer{}
	cfg := opts(true)
	cfg.Workers = 16
	cfg.CASRetries = 1
	e := engine.New(s, o, cfg)
	defer e.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	const n = 128
	var wg sync.WaitGroup
	seq := make(chan uint64, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			b, err := e.Submit(ctx, ev("hot", 40))
			if err != nil {
				t.Error(err)
				return
			}
			var r analytics.Result
			if err = json.Unmarshal(b, &r); err != nil {
				t.Error(err)
				return
			}
			seq <- r.Sequence
		}()
	}
	wg.Wait()
	close(seq)
	seen := map[uint64]bool{}
	for v := range seq {
		if seen[v] {
			t.Errorf("duplicate sequence %d", v)
		}
		seen[v] = true
	}
	if len(seen) != n || s.reads.Load() != 1 || s.writes.Load() != n || o.conflict.Load() != 0 {
		t.Fatalf("commits=%d reads=%d writes=%d conflicts=%d", len(seen), s.reads.Load(), s.writes.Load(), o.conflict.Load())
	}
	if r := latest(t, e, "hot"); r.Sequence != n {
		t.Fatal(r)
	}
}
func TestLocalSnapshotRevalidatedAcrossInstances(t *testing.T) {
	s := &countedStore{Store: teststore.New()}
	o := &observer{}
	a := engine.New(s, o, opts(true))
	defer a.Close()
	b := engine.New(s, o, opts(true))
	defer b.Close()
	if r := submit(t, a, ev("same", 20)); r.Sequence != 1 {
		t.Fatal(r)
	}
	if r := submit(t, b, ev("same", 30)); r.Sequence != 2 {
		t.Fatal(r)
	}
	if r := submit(t, a, ev("same", 40)); r.Sequence != 3 {
		t.Fatal(r)
	}
	if r := latest(t, b, "same"); r.Sequence != 3 || r.CPU.Actual != 40 {
		t.Fatal(r)
	}
	if s.reads.Load() != 2 || s.writes.Load() != 4 || o.conflict.Load() != 1 {
		t.Fatalf("reads=%d writes=%d conflicts=%d", s.reads.Load(), s.writes.Load(), o.conflict.Load())
	}
}
