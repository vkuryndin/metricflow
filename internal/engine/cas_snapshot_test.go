package engine_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vkuryndin/metricflow/internal/analytics"
	"github.com/vkuryndin/metricflow/internal/engine"
	"github.com/vkuryndin/metricflow/internal/teststore"
)

// Inject one external commit before the first CAS to force a real conflict.
type snapshotStore struct {
	*teststore.Store
	reads  atomic.Int64
	writes atomic.Int64
}

func (s *snapshotStore) GetState(ctx context.Context, id string) ([]byte, error) {
	s.reads.Add(1)
	return s.Store.GetState(ctx, id)
}

func (s *snapshotStore) CompareAndSet(ctx context.Context, id string, old, state, cache []byte, ttl time.Duration) (bool, []byte, error) {
	if s.writes.Add(1) == 1 {
		var external analytics.State
		external.Append(ev(id, 20))
		ok, _, err := s.Store.CompareAndSet(ctx, id, nil, external.Encode(), nil, ttl)
		if err != nil || !ok {
			panic("test fixture could not commit external event")
		}
	}
	return s.Store.CompareAndSet(ctx, id, old, state, cache, ttl)
}

func TestCASRetryUsesReturnedSnapshot(t *testing.T) {
	s := &snapshotStore{Store: teststore.New()}
	o := &observer{}
	e := engine.New(s, o, opts(true))
	defer e.Close()
	r := submit(t, e, ev("snapshot", 40))
	if r.Sequence != 2 || r.WindowSize != 2 || r.CPU.Actual != 40 {
		t.Fatalf("incorrect state after conflict: %+v", r)
	}
	if s.reads.Load() != 1 || s.writes.Load() != 2 || o.conflict.Load() != 1 || o.processed.Load() != 1 {
		t.Fatalf("reads=%d writes=%d conflicts=%d processed=%d", s.reads.Load(), s.writes.Load(), o.conflict.Load(), o.processed.Load())
	}
	cached := latest(t, e, "snapshot")
	if cached.Sequence != r.Sequence || cached.CPU.Actual != r.CPU.Actual {
		t.Fatalf("invalid cached result: %+v", cached)
	}
}
