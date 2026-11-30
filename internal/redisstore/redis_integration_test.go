package redisstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vkuryndin/metricflow/internal/analytics"
	"github.com/vkuryndin/metricflow/internal/config"
	"github.com/vkuryndin/metricflow/internal/engine"
)

func fixture(t testing.TB) (*Store, Options) {
	t.Helper()
	// Local runs use config.json; CI supplies an isolated Redis via environment.
	var addr, password string
	var db int
	c, err := config.LoadFile(filepath.Join("..", "..", config.DefaultPath))
	if err == nil {
		addr, password, db = c.RedisAddr, c.RedisPassword, c.RedisDB
	} else if errors.Is(err, os.ErrNotExist) {
		addr, password = os.Getenv("REDIS_TEST_ADDR"), os.Getenv("REDIS_TEST_PASSWORD")
		if addr == "" {
			if os.Getenv("REDIS_TEST_REQUIRED") == "1" {
				t.Fatal("config.json or CI Redis configuration required")
			}
			t.Skip("create config.json from config.example.json to run real Redis tests")
		}
	} else {
		t.Fatal(err)
	}
	o := Options{Addr: addr, Password: password, DB: db, Prefix: fmt.Sprintf("metricflow:test:%d:%d:", os.Getpid(), time.Now().UnixNano()), PoolSize: 32, Timeout: 2 * time.Second}
	s := New(o)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := s.Ping(ctx); err != nil {
		_ = s.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		var keys []string
		it := s.client.Scan(ctx, 0, o.Prefix+"*", 100).Iterator()
		for it.Next(ctx) {
			keys = append(keys, it.Val())
		}
		if err := it.Err(); err != nil {
			t.Errorf("cleanup scan: %v", err)
		}
		if len(keys) > 0 {
			if err := s.client.Del(ctx, keys...).Err(); err != nil {
				t.Errorf("cleanup delete: %v", err)
			}
		}
		_ = s.Close()
	})
	return s, o
}
func TestRedisCASAndTTL(t *testing.T) {
	s, _ := fixture(t)
	ctx := context.Background()
	raw := []byte{0, 1, 0, 255}
	second := []byte{0, 2, 255}
	cache := []byte(`{"result":1}`)
	if b, e := s.GetState(ctx, "a"); e != nil || len(b) != 0 {
		t.Fatal(b, e)
	}
	// A non-empty expected state for an absent device is a conflict, with no snapshot.
	if ok, current, e := s.CompareAndSet(ctx, "missing", raw, second, nil, time.Second); e != nil || ok || current != nil {
		t.Fatal(ok, current, e)
	}
	if b, e := s.GetState(ctx, "missing"); e != nil || len(b) != 0 {
		t.Fatal("conflict changed state", b, e)
	}
	if ok, current, e := s.CompareAndSet(ctx, "a", nil, raw, cache, 500*time.Millisecond); e != nil || !ok || current != nil {
		t.Fatal(ok, current, e)
	}
	if b, e := s.GetState(ctx, "a"); e != nil || !bytes.Equal(b, raw) {
		t.Fatal(b, e)
	}
	if b, e := s.GetCache(ctx, "a"); e != nil || !bytes.Equal(b, cache) {
		t.Fatal(b, e)
	}
	if ok, current, e := s.CompareAndSet(ctx, "a", nil, second, nil, time.Second); e != nil || ok || !bytes.Equal(current, raw) {
		t.Fatal(ok, current, e)
	}
	if ok, current, e := s.CompareAndSet(ctx, "a", []byte("incorrect"), second, nil, time.Second); e != nil || ok || !bytes.Equal(current, raw) {
		t.Fatal(ok, current, e)
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		b, e := s.GetCache(ctx, "a")
		if e != nil {
			t.Fatal(e)
		}
		if len(b) == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("cache TTL not applied")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if b, e := s.GetState(ctx, "a"); e != nil || !bytes.Equal(b, raw) {
		t.Fatal("state expired", b, e)
	}
	if ok, current, e := s.CompareAndSet(ctx, "a", raw, second, cache, time.Minute); e != nil || !ok || current != nil {
		t.Fatal(ok, current, e)
	}
	if ok, current, e := s.CompareAndSet(ctx, "a", second, raw, nil, time.Minute); e != nil || !ok || current != nil {
		t.Fatal(ok, current, e)
	}
	if b, e := s.GetCache(ctx, "a"); e != nil || len(b) != 0 {
		t.Fatal("stale cache", b, e)
	}
	if b, e := s.GetState(ctx, "b"); e != nil || len(b) != 0 {
		t.Fatal("cross-device leak", b, e)
	}
}
func settings(cache bool) engine.Options {
	return engine.Options{Workers: 4, Queue: 256, CASRetries: 128, CacheEnabled: cache, CacheTTL: time.Minute}
}
func sample(id string, i int) analytics.Event {
	return analytics.Event{DeviceID: id, Timestamp: time.Unix(1700000000+int64(i), 0), CPU: float64(40 + i%3), RPS: float64(1000 + i%7)}
}
func TestRedisTwoInstances(t *testing.T) {
	a, o := fixture(t)
	b := New(o)
	defer b.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	x, y := engine.New(a, nil, settings(true)), engine.New(b, nil, settings(true))
	defer x.Close()
	defer y.Close()
	const count = 120
	var wg sync.WaitGroup
	seq := make(chan uint64, count)
	errs := make(chan error, count)
	for i := 0; i < count; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			e := x
			if i%2 == 1 {
				e = y
			}
			data, err := e.Submit(ctx, sample("shared", i))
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
	close(seq)
	close(errs)
	for e := range errs {
		t.Error(e)
	}
	seen := map[uint64]bool{}
	for n := range seq {
		if seen[n] {
			t.Errorf("duplicate sequence %d", n)
		}
		seen[n] = true
	}
	if len(seen) != count {
		t.Fatalf("commits %d/%d", len(seen), count)
	}
	data, err := y.Latest(ctx, "shared")
	if err != nil {
		t.Fatal(err)
	}
	var r analytics.Result
	if err = json.Unmarshal(data, &r); err != nil || r.Sequence != count || r.WindowSize != 50 || !r.Ready {
		t.Fatal(r, err)
	}
	raw, err := a.GetState(ctx, "shared")
	if err != nil {
		t.Fatal(err)
	}
	state, err := analytics.Decode(raw)
	if err != nil || state.Sequence != count {
		t.Fatal(state.Sequence, err)
	}
	uncached := engine.New(b, nil, settings(false))
	defer uncached.Close()
	without, err := uncached.Latest(ctx, "shared")
	if err != nil || !bytes.Equal(data, without) {
		t.Fatalf("cache changed semantics %v", err)
	}
	if _, err := uncached.Submit(ctx, sample("shared", count)); err != nil {
		t.Fatal(err)
	}
	after, err := x.Latest(ctx, "shared")
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(after, &r); err != nil || r.Sequence != count+1 {
		t.Fatal(r, err)
	}
}

// All concurrent writes to one device in one process must succeed even with
// a single CAS attempt. No retry-budget increase can mask a local conflict.
func TestRedisLocalHotDeviceSingleAttempt(t *testing.T) {
	s, _ := fixture(t)
	cfg := settings(true)
	cfg.Workers, cfg.CASRetries = 16, 1
	e := engine.New(s, nil, cfg)
	defer e.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	const n = 64
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if _, err := e.Submit(ctx, sample("local-hot", i)); err != nil {
				t.Error(err)
			}
		}(i)
	}
	wg.Wait()
	raw, err := s.GetState(ctx, "local-hot")
	if err != nil {
		t.Fatal(err)
	}
	st, err := analytics.Decode(raw)
	if err != nil || st.Sequence != n {
		t.Fatalf("sequence=%d err=%v", st.Sequence, err)
	}
}

func TestRedisConnectionFailure(t *testing.T) {
	s := New(Options{Addr: "127.0.0.1:0", Prefix: "unreachable:", PoolSize: 1, Timeout: 50 * time.Millisecond})
	defer s.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if e := s.Ping(ctx); e == nil {
		t.Fatal("unexpected Redis on port 0")
	}
}
func BenchmarkRedisSubmit(b *testing.B) {
	s, _ := fixture(b)
	e := engine.New(s, nil, settings(true))
	defer e.Close()
	ctx := context.Background()
	v := sample("bench", 0)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := e.Submit(ctx, v); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
}
func BenchmarkRedisLatest(b *testing.B) {
	for _, cache := range []bool{true, false} {
		b.Run(fmt.Sprintf("cache_%t", cache), func(b *testing.B) {
			s, _ := fixture(b)
			cfg := settings(cache)
			cfg.CacheTTL = time.Hour
			e := engine.New(s, nil, cfg)
			defer e.Close()
			ctx := context.Background()
			for i := 0; i < 51; i++ {
				if _, err := e.Submit(ctx, sample("bench", i)); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := e.Latest(ctx, "bench"); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
		})
	}
}

func BenchmarkRedisSubmitParallel(b *testing.B) {
	for _, hot := range []bool{false, true} {
		b.Run(fmt.Sprintf("hot_device_%t", hot), func(b *testing.B) {
			s, _ := fixture(b)
			cfg := settings(true)
			cfg.Workers = 16
			cfg.Queue = 2048
			e := engine.New(s, nil, cfg)
			defer e.Close()
			ctx := context.Background()
			var worker atomic.Uint64
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				id := "shared"
				if !hot {
					id = fmt.Sprintf("device-%d", worker.Add(1))
				}
				v := sample(id, 0)
				for pb.Next() {
					if _, err := e.Submit(ctx, v); err != nil {
						b.Error(err)
						return
					}
				}
			})
			b.StopTimer()
		})
	}
}

// Verify exact persisted state after rotating buffers across devices sharing a stripe.
func TestRedisReusedStateBuffers(t *testing.T) {
	s, _ := fixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cfg := settings(true)
	cfg.CASRetries = 1
	e := engine.New(s, nil, cfg)
	defer e.Close()
	// FNV-1a modulo 256 maps both identifiers to stripe 151.
	ids := []string{"device-25", "device-50"}
	var expected [2]analytics.State
	for i := 0; i < 70; i++ {
		for j, id := range ids {
			v := sample(id, i*2+j)
			expected[j].Append(v)
			data, err := e.Submit(ctx, v)
			if err != nil {
				t.Fatal(err)
			}
			want, err := expected[j].Latest(id)
			if err != nil {
				t.Fatal(err)
			}
			encoded, err := json.Marshal(want)
			if err != nil || !bytes.Equal(data, encoded) {
				t.Fatalf("%s sequence %d: incorrect response: %v", id, i+1, err)
			}
		}
	}
	for j, id := range ids {
		raw, err := s.GetState(ctx, id)
		if err != nil || !bytes.Equal(raw, expected[j].Encode()) {
			t.Fatalf("%s: incorrect persisted state: %v", id, err)
		}
		cached, err := s.GetCache(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		want, err := expected[j].Latest(id)
		if err != nil {
			t.Fatal(err)
		}
		encoded, err := json.Marshal(want)
		if err != nil || !bytes.Equal(cached, encoded) {
			t.Fatalf("%s: incorrect cache: %v", id, err)
		}
	}
}

func TestRedisKeyNames(t *testing.T) {
	s := &Store{prefix: "metricflow:v1:"}
	state, cache := s.keys("iot-01")
	if state != "metricflow:v1:{iot-01}:state" || cache != "metricflow:v1:{iot-01}:cache" {
		t.Fatal(state, cache)
	}
}

func TestRedisCacheRefill(t *testing.T) {
	a, o := fixture(t)
	b := New(o)
	defer b.Close()
	ctx := context.Background()
	writer := engine.New(a, nil, settings(false))
	defer writer.Close()
	reader := engine.New(b, nil, settings(true))
	defer reader.Close()
	original, err := writer.Submit(ctx, sample("refill", 1))
	if err != nil {
		t.Fatal(err)
	}
	old, err := a.GetState(ctx, "refill")
	if err != nil {
		t.Fatal(err)
	}
	data, err := reader.Latest(ctx, "refill")
	if err != nil || !bytes.Equal(data, original) {
		t.Fatal(string(data), err)
	}
	cached, err := a.GetCache(ctx, "refill")
	if err != nil || !bytes.Equal(cached, original) {
		t.Fatal(string(cached), err)
	}
	if ttl, err := a.client.PTTL(ctx, a.cacheKey("refill")).Result(); err != nil || ttl <= 0 || ttl > time.Minute {
		t.Fatal(ttl, err)
	}
	// A later writer deletes the old cache. A delayed reader cannot republish it.
	newer, err := writer.Submit(ctx, sample("refill", 2))
	if err != nil {
		t.Fatal(err)
	}
	if err := b.FillCacheIfCurrent(ctx, "refill", old, original, time.Minute); err != nil {
		t.Fatal(err)
	}
	if cached, err := a.GetCache(ctx, "refill"); err != nil || len(cached) != 0 {
		t.Fatal(string(cached), err)
	}
	got, err := reader.Latest(ctx, "refill")
	if err != nil || !bytes.Equal(got, newer) {
		t.Fatal(string(got), err)
	}
	if err := b.FillCacheIfCurrent(ctx, "refill", old, original, time.Minute); err != nil {
		t.Fatal(err)
	}
	if cached, err := a.GetCache(ctx, "refill"); err != nil || !bytes.Equal(cached, newer) {
		t.Fatal(string(cached), err)
	}
	// Invalid cached JSON is recovered without modifying authoritative state.
	if err := a.client.Set(ctx, a.cacheKey("refill"), "broken", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	if got, err := reader.Latest(ctx, "refill"); err != nil || !bytes.Equal(got, newer) {
		t.Fatal(string(got), err)
	}
	if cached, err := a.GetCache(ctx, "refill"); err != nil || !bytes.Equal(cached, newer) {
		t.Fatal(string(cached), err)
	}
	if err := b.FillCacheIfCurrent(ctx, "missing", old, original, time.Minute); err != nil {
		t.Fatal(err)
	}
	if cached, err := a.GetCache(ctx, "missing"); err != nil || len(cached) != 0 {
		t.Fatal(string(cached), err)
	}
	if ttl, err := a.client.PTTL(ctx, a.stateKey("refill")).Result(); err != nil || ttl != -1 {
		t.Fatal(ttl, err)
	}
}
