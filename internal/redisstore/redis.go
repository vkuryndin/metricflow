// Package redisstore is the production shared-state and result cache adapter.
package redisstore

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

type Options struct {
	Addr, Password, Prefix string
	DB, PoolSize           int
	Timeout                time.Duration
	Observe                func(string, time.Duration, error)
}
type Store struct {
	client         *redis.Client
	prefix         string
	observe        func(string, time.Duration, error)
	getStateErrors atomic.Uint64
}

func New(o Options) *Store {
	return &Store{client: redis.NewClient(&redis.Options{Addr: o.Addr, Password: o.Password, DB: o.DB, PoolSize: o.PoolSize, MaxRetries: -1, DialTimeout: o.Timeout, ReadTimeout: o.Timeout, WriteTimeout: o.Timeout, PoolTimeout: o.Timeout, ContextTimeoutEnabled: true}), prefix: o.Prefix, observe: o.Observe}
}
func (s *Store) Close() error { return s.client.Close() }
func (s *Store) record(op string, start time.Time, err error) {
	if s.observe != nil {
		s.observe(op, time.Since(start), err)
	}
}
func (s *Store) Ping(ctx context.Context) (err error) {
	start := time.Now()
	defer func() { s.record("ping", start, err) }()
	return s.client.Ping(ctx).Err()
}
func (s *Store) stateKey(id string) string { return s.prefix + "{" + id + "}:state" }
func (s *Store) cacheKey(id string) string { return s.prefix + "{" + id + "}:cache" }
func (s *Store) keys(id string) (string, string) {
	return s.stateKey(id), s.cacheKey(id)
}
func (s *Store) get(ctx context.Context, key string) ([]byte, error) {
	b, err := s.client.Get(ctx, key).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil, nil
	}
	return b, err
}
func (s *Store) GetState(ctx context.Context, id string) (b []byte, err error) {
	start := time.Now()
	defer func() {
		s.record("get_state", start, err)
		if err == nil {
			return
		}
		n := s.getStateErrors.Add(1)
		// Bound diagnostic logging under load. No event contents or credentials.
		if n > 10 && n%1000 != 0 {
			return
		}
		attrs := []any{
			"error_number", n,
			"error", err.Error(),
			"error_type", fmt.Sprintf("%T", err),
			"context_error", ctx.Err(),
			"elapsed", time.Since(start),
			"pool", fmt.Sprintf("%+v", s.client.PoolStats()),
		}
		if deadline, ok := ctx.Deadline(); ok {
			attrs = append(attrs, "deadline_remaining_at_start", deadline.Sub(start), "deadline_remaining_at_end", time.Until(deadline))
		}
		slog.Warn("Redis get_state diagnostic", attrs...)
	}()
	return s.get(ctx, s.stateKey(id))
}
func (s *Store) GetCache(ctx context.Context, id string) (b []byte, err error) {
	start := time.Now()
	defer func() { s.record("get_cache", start, err) }()
	return s.get(ctx, s.cacheKey(id))
}

// All statistical calculations take place in Go. Lua is used only for atomic
// comparison and publication of two keys. No expiring state keys are used.
// Delete old cache before writing state: if memory pressure rejects a write,
// readers cannot observe a stale cache. A rejected cache write degrades to a miss.
var cas = redis.NewScript(`
local current=redis.call('GET',KEYS[1])
if ARGV[1]=='0' then
 if current then return current end
elseif not current or current~=ARGV[2] then return current or '' end
redis.call('DEL',KEYS[2])
redis.call('SET',KEYS[1],ARGV[3])
if ARGV[4]~='' then
 redis.pcall('SET',KEYS[2],ARGV[4],'PX',ARGV[5])
end
return 1
`)

func (s *Store) CompareAndSet(ctx context.Context, id string, expected, state, cache []byte, ttl time.Duration) (ok bool, current []byte, err error) {
	start := time.Now()
	defer func() { s.record("cas", start, err) }()
	sk, ck := s.keys(id)
	exists := "0"
	if len(expected) > 0 {
		exists = "1"
	}
	// go-redis supports binary-safe []byte arguments; avoid copying buffers to strings.
	// An integer 1 means commit; a binary-safe bulk string means conflict.
	// Empty string means the state disappeared. No extra GET on a retry.
	reply, err := cas.Run(ctx, s.client, []string{sk, ck}, exists, expected, state, cache, ttl.Milliseconds()).Result()
	if err != nil {
		return false, nil, err
	}
	switch value := reply.(type) {
	case int64:
		if value == 1 {
			return true, nil, nil
		}
	case string:
		if value == "" {
			return false, nil, nil
		}
		return false, []byte(value), nil
	}
	return false, nil, fmt.Errorf("unexpected CAS response type or value: %T", reply)
}

// A read miss may be filled only while the exact binary state used for the
// calculation is still current. Do not touch the state or its lifetime.
var fillCache = redis.NewScript(`
local current=redis.call('GET',KEYS[1])
if not current or current~=ARGV[1] then return 0 end
redis.call('SET',KEYS[2],ARGV[2],'PX',ARGV[3])
return 1
`)

func (s *Store) FillCacheIfCurrent(ctx context.Context, id string, expected, data []byte, ttl time.Duration) (err error) {
	start := time.Now()
	defer func() { s.record("fill_cache", start, err) }()
	sk, ck := s.keys(id)
	return fillCache.Run(ctx, s.client, []string{sk, ck}, expected, data, ttl.Milliseconds()).Err()
}
