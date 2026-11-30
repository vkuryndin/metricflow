// Package teststore provides a deterministic, process-local fake used only in tests.
package teststore

import (
	"bytes"
	"context"
	"sync"
	"time"
)

type item struct {
	state, cache []byte
	expires      time.Time
}
type Store struct {
	mu    sync.Mutex
	items map[string]item
}

func New() *Store                               { return &Store{items: make(map[string]item)} }
func (s *Store) Ping(ctx context.Context) error { return ctx.Err() }
func (s *Store) GetState(ctx context.Context, id string) ([]byte, error) {
	if e := ctx.Err(); e != nil {
		return nil, e
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return bytes.Clone(s.items[id].state), nil
}
func (s *Store) GetCache(ctx context.Context, id string) ([]byte, error) {
	if e := ctx.Err(); e != nil {
		return nil, e
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	v := s.items[id]
	if time.Now().After(v.expires) {
		return nil, nil
	}
	return bytes.Clone(v.cache), nil
}
func (s *Store) CompareAndSet(ctx context.Context, id string, expected, state, cache []byte, ttl time.Duration) (bool, []byte, error) {
	if e := ctx.Err(); e != nil {
		return false, nil, e
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !bytes.Equal(expected, s.items[id].state) {
		return false, bytes.Clone(s.items[id].state), nil
	}
	s.items[id] = item{bytes.Clone(state), bytes.Clone(cache), time.Now().Add(ttl)}
	return true, nil, nil
}

func (s *Store) FillCacheIfCurrent(ctx context.Context, id string, expected, data []byte, ttl time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.items[id]
	if ok && len(v.state) > 0 && bytes.Equal(v.state, expected) {
		v.cache = bytes.Clone(data)
		v.expires = time.Now().Add(ttl)
		s.items[id] = v
	}
	return nil
}
