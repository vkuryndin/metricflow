package engine_test

import (
	"bytes"
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vkuryndin/metricflow/internal/engine"
	"github.com/vkuryndin/metricflow/internal/teststore"
)

type refillStore struct {
	*teststore.Store
	reads, fills atomic.Int64
	beforeFill   func()
	fillErr      error
}

func (s *refillStore) GetState(ctx context.Context, id string) ([]byte, error) {
	s.reads.Add(1)
	return s.Store.GetState(ctx, id)
}
func (s *refillStore) FillCacheIfCurrent(ctx context.Context, id string, expected, data []byte, ttl time.Duration) error {
	s.fills.Add(1)
	if s.beforeFill != nil {
		s.beforeFill()
	}
	if s.fillErr != nil {
		return s.fillErr
	}
	return s.Store.FillCacheIfCurrent(ctx, id, expected, data, ttl)
}
func TestCacheRefillAndHit(t *testing.T) {
	ctx := context.Background()
	s := &refillStore{Store: teststore.New()}
	o := &observer{}
	writer := engine.New(s, nil, opts(false))
	defer writer.Close()
	reader := engine.New(s, o, opts(true))
	defer reader.Close()
	original, err := writer.Submit(ctx, ev("a", 40))
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		b, err := reader.Latest(ctx, "a")
		if err != nil || !bytes.Equal(original, b) {
			t.Fatal(string(b), err)
		}
	}
	if s.reads.Load() != 2 || s.fills.Load() != 1 || o.miss.Load() != 1 || o.hit.Load() != 1 || o.processed.Load() != 0 {
		t.Fatalf("reads=%d fills=%d miss=%d hit=%d processed=%d", s.reads.Load(), s.fills.Load(), o.miss.Load(), o.hit.Load(), o.processed.Load())
	}
	if _, err := reader.Latest(ctx, "missing"); !errors.Is(err, engine.ErrNotFound) || s.fills.Load() != 1 {
		t.Fatal(err, s.fills.Load())
	}
	if _, err := writer.Latest(ctx, "a"); err != nil || s.fills.Load() != 1 {
		t.Fatal(err, s.fills.Load())
	}
}
func TestCacheRefillCannotOverwriteConcurrentWrite(t *testing.T) {
	ctx := context.Background()
	s := &refillStore{Store: teststore.New()}
	initial := engine.New(s, nil, opts(false))
	defer initial.Close()
	writer := engine.New(s, nil, opts(true))
	defer writer.Close()
	reader := engine.New(s, nil, opts(true))
	defer reader.Close()
	old, err := initial.Submit(ctx, ev("a", 40))
	if err != nil {
		t.Fatal(err)
	}
	var newer []byte
	s.beforeFill = func() {
		var err error
		newer, err = writer.Submit(ctx, ev("a", 80))
		if err != nil {
			t.Fatal(err)
		}
	}
	got, err := reader.Latest(ctx, "a")
	if err != nil || !bytes.Equal(got, old) {
		t.Fatal(string(got), err)
	}
	got, err = reader.Latest(ctx, "a")
	if err != nil || !bytes.Equal(got, newer) {
		t.Fatal(string(got), err)
	}
	if s.fills.Load() != 1 {
		t.Fatal(s.fills.Load())
	}
}
func TestCacheRefillFailureDoesNotDiscardResult(t *testing.T) {
	ctx := context.Background()
	s := &refillStore{Store: teststore.New(), fillErr: errors.New("cache write unavailable")}
	writer := engine.New(s, nil, opts(false))
	defer writer.Close()
	reader := engine.New(s, nil, opts(true))
	defer reader.Close()
	original, err := writer.Submit(ctx, ev("a", 40))
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		b, err := reader.Latest(ctx, "a")
		if err != nil || !bytes.Equal(original, b) {
			t.Fatal(string(b), err)
		}
	}
	if s.fills.Load() != 2 {
		t.Fatal(s.fills.Load())
	}
}
