package engine_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vkuryndin/metricflow/internal/analytics"
	"github.com/vkuryndin/metricflow/internal/engine"
	"github.com/vkuryndin/metricflow/internal/teststore"
)

func TestSnapshotBufferRotation(t *testing.T) {
	s := &countedStore{Store: teststore.New()}
	cfg := opts(false)
	cfg.CASRetries = 1
	e := engine.New(s, nil, cfg)
	defer e.Close()
	var expected analytics.State
	for i := 0; i < 150; i++ {
		v := ev("rotation", float64(i%100))
		expected.Append(v)
		if r := submit(t, e, v); r.Sequence != expected.Sequence {
			t.Fatal(r)
		}
	}
	raw, err := s.Store.GetState(context.Background(), "rotation")
	if err != nil {
		t.Fatal(err)
	}
	got, err := analytics.Decode(raw)
	if err != nil || got != expected || s.reads.Load() != 1 || s.writes.Load() != 150 {
		t.Fatalf("state=%v reads=%d writes=%d", err, s.reads.Load(), s.writes.Load())
	}
}

// These IDs collide under the engine's FNV-1a hash modulo 256.
func TestSnapshotBufferStripeCollision(t *testing.T) {
	s := &countedStore{Store: teststore.New()}
	cfg := opts(false)
	cfg.CASRetries = 1
	e := engine.New(s, nil, cfg)
	defer e.Close()
	ids := []string{"device-25", "device-50"}
	states := make([]analytics.State, len(ids))
	for i := 0; i < 120; i++ {
		for j, id := range ids {
			v := ev(id, float64((i+j)%100))
			states[j].Append(v)
			if r := submit(t, e, v); r.Sequence != states[j].Sequence {
				t.Fatal(r)
			}
		}
	}
	for j, id := range ids {
		raw, err := s.Store.GetState(context.Background(), id)
		if err != nil {
			t.Fatal(err)
		}
		got, err := analytics.Decode(raw)
		if err != nil || got != states[j] {
			t.Fatalf("%s: %v", id, err)
		}
	}
	if s.reads.Load() != 240 || s.writes.Load() != 240 {
		t.Fatalf("reads=%d writes=%d", s.reads.Load(), s.writes.Load())
	}
}

type ambiguousWriteStore struct {
	*countedStore
	fail atomic.Bool
}

func (s *ambiguousWriteStore) CompareAndSet(ctx context.Context, id string, old, st, cache []byte, ttl time.Duration) (bool, []byte, error) {
	ok, current, err := s.countedStore.CompareAndSet(ctx, id, old, st, cache, ttl)
	if err == nil && ok && s.fail.Swap(false) {
		return false, nil, errors.New("connection lost after commit")
	}
	return ok, current, err
}

func TestSnapshotBufferAmbiguousWrite(t *testing.T) {
	s := &ambiguousWriteStore{countedStore: &countedStore{Store: teststore.New()}}
	cfg := opts(false)
	cfg.CASRetries = 1
	e := engine.New(s, nil, cfg)
	defer e.Close()
	submit(t, e, ev("a", 20))
	submit(t, e, ev("a", 30))
	s.fail.Store(true)
	if _, err := e.Submit(context.Background(), ev("a", 40)); !errors.Is(err, engine.ErrStorage) {
		t.Fatal(err)
	}
	if r := submit(t, e, ev("a", 50)); r.Sequence != 4 || r.CPU.RollingAverage != 35 {
		t.Fatal(r)
	}
	if s.reads.Load() != 2 || s.writes.Load() != 4 {
		t.Fatalf("reads=%d writes=%d", s.reads.Load(), s.writes.Load())
	}
}
