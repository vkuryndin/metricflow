package httpapi

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestLimiterRefillAndClockRegression(t *testing.T) {
	now := time.Unix(100, 0)
	l := newLimiter(10, 2, func() time.Time { return now })
	if !l.Allow() || !l.Allow() || l.Allow() {
		t.Fatal("initial burst")
	}
	now = now.Add(50 * time.Millisecond)
	if l.Allow() {
		t.Fatal("fractional token")
	}
	now = now.Add(50 * time.Millisecond)
	if !l.Allow() || l.Allow() {
		t.Fatal("refill")
	}
	now = now.Add(-time.Second)
	if l.Allow() {
		t.Fatal("clock regression")
	}
	now = time.Unix(100, 100000000)
	if l.Allow() {
		t.Fatal("clock rewind minted tokens")
	}
	now = now.Add(time.Hour)
	if !l.Allow() || !l.Allow() || l.Allow() {
		t.Fatal("burst cap")
	}
}
func TestLimiterConcurrentBurst(t *testing.T) {
	l := newLimiter(1000, 5000, func() time.Time { return time.Unix(100, 0) })
	var wg sync.WaitGroup
	var accepted atomic.Int64
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 1000; j++ {
				if l.Allow() {
					accepted.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	if accepted.Load() != 5000 {
		t.Fatalf("accepted %d", accepted.Load())
	}
}
func BenchmarkLimiterParallel(b *testing.B) {
	l := newLimiter(10000000, 10000000, time.Now)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			l.Allow()
		}
	})
}
