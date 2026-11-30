package httpapi

import (
	"math"
	"sync"
	"time"
)

// Limiter is a per-process token bucket. Clock sampling and reservation are
// serialized (as in UserFlow); a delayed goroutine cannot rewind the clock.
// Nil disables rate limiting. All analysis routes share one burst.
type Limiter struct {
	mu                  sync.Mutex
	rate, burst, tokens float64
	last                time.Time
	now                 func() time.Time
}

func NewLimiter(rps float64, burst int) *Limiter {
	if rps <= 0 || math.IsNaN(rps) || math.IsInf(rps, 0) || burst < 1 {
		panic("invalid rate limiter")
	}
	return newLimiter(rps, burst, time.Now)
}
func newLimiter(rps float64, burst int, now func() time.Time) *Limiter {
	return &Limiter{rate: rps, burst: float64(burst), tokens: float64(burst), last: now(), now: now}
}
func (l *Limiter) Allow() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	if now.After(l.last) {
		l.tokens = math.Min(l.burst, l.tokens+now.Sub(l.last).Seconds()*l.rate)
		l.last = now
	}
	if l.tokens < 1 {
		return false
	}
	l.tokens--
	return true
}
