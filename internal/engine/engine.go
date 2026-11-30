// Package engine coordinates workers, shared storage and statistical analysis.
package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"time"

	"github.com/vkuryndin/metricflow/internal/analytics"
)

var (
	ErrInvalid  = errors.New("invalid telemetry")
	ErrNotFound = errors.New("device not found")
	ErrBusy     = errors.New("processing queue full")
	ErrClosed   = errors.New("service stopping")
	ErrStorage  = errors.New("storage unavailable")
	ErrConflict = errors.New("concurrent update retry budget exhausted")
)

type Store interface {
	GetState(context.Context, string) ([]byte, error)
	GetCache(context.Context, string) ([]byte, error)
	// FillCacheIfCurrent may publish a reconstructed result only if the state
	// still matches expected. It must not modify state or retain input slices.
	FillCacheIfCurrent(context.Context, string, []byte, []byte, time.Duration) error
	// On a conflict, return the current state from the same atomic operation.
	// On success the returned state is nil. A missing current state is nil.
	// Implementations must not modify or retain the input byte slices after
	// returning. Returned snapshots must not alias any input slice.
	CompareAndSet(context.Context, string, []byte, []byte, []byte, time.Duration) (bool, []byte, error)
	Ping(context.Context) error
}

type Observer interface {
	Processed(analytics.Result)
	CacheLookup(bool)
	Conflict()
	Rejected()
}

type Options struct {
	Workers, Queue, CASRetries int
	CacheEnabled               bool
	CacheTTL                   time.Duration
}
type response struct {
	data []byte
	err  error
}
type job struct {
	ctx   context.Context
	event analytics.Event
	reply chan response
}

// Each stripe has a context-aware gate and at most one committed snapshot.
// The snapshot is only an expected value for CAS, never authoritative data.
const writeStripeCount = 256

type writeStripe struct {
	gate    chan struct{}
	id      string
	raw     []byte
	scratch []byte // separate from raw; reusable only while holding gate
}

func stripeIndex(id string) uint32 {
	h := uint32(2166136261)
	for i := 0; i < len(id); i++ {
		h = (h ^ uint32(id[i])) * 16777619
	}
	return h % writeStripeCount
}

type Engine struct {
	store    Store
	observer Observer
	opts     Options
	jobs     chan job
	stop     context.Context
	cancel   context.CancelFunc
	wg       sync.WaitGroup
	stripes  [writeStripeCount]writeStripe
}

func New(store Store, observer Observer, opts Options) *Engine {
	if store == nil || opts.Workers < 1 || opts.Queue < 1 || opts.CASRetries < 1 || (opts.CacheEnabled && opts.CacheTTL <= 0) {
		panic("invalid engine configuration")
	}
	ctx, cancel := context.WithCancel(context.Background())
	e := &Engine{store: store, observer: observer, opts: opts, jobs: make(chan job, opts.Queue), stop: ctx, cancel: cancel}
	for i := range e.stripes {
		e.stripes[i].gate = make(chan struct{}, 1)
	}
	for i := 0; i < opts.Workers; i++ {
		e.wg.Add(1)
		go e.worker()
	}
	return e
}

func (e *Engine) worker() {
	defer e.wg.Done()
	for {
		select {
		case <-e.stop.Done():
			return
		case j := <-e.jobs:
			if err := e.stop.Err(); err != nil {
				j.reply <- response{err: ErrClosed}
				return
			}
			ctx, cancel := context.WithCancel(j.ctx)
			release := context.AfterFunc(e.stop, cancel)
			b, err := e.process(ctx, j.event)
			release()
			cancel()
			j.reply <- response{b, err} // buffered; never block on disconnected clients
		}
	}
}

func (e *Engine) Close()           { e.cancel(); e.wg.Wait() }
func (e *Engine) QueueLength() int { return len(e.jobs) }

func ValidID(id string) bool {
	if len(id) == 0 || len(id) > 64 {
		return false
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-' || c == '.') {
			return false
		}
	}
	return true
}

func ValidEvent(v analytics.Event) bool {
	// Bound timestamps to representable Unix nanoseconds; no event-time ordering guarantee.
	return ValidID(v.DeviceID) && !v.Timestamp.IsZero() && v.Timestamp.Year() >= 1970 && v.Timestamp.Year() <= 2200 && analytics.ValidPoint(v.CPU, v.RPS)
}

func (e *Engine) Submit(ctx context.Context, event analytics.Event) ([]byte, error) {
	if !ValidEvent(event) {
		return nil, ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if e.stop.Err() != nil {
		return nil, ErrClosed
	}
	j := job{ctx: ctx, event: event, reply: make(chan response, 1)}
	select {
	case e.jobs <- j:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-e.stop.Done():
		return nil, ErrClosed
	default:
		if e.observer != nil {
			e.observer.Rejected()
		}
		return nil, ErrBusy
	}
	select {
	case r := <-j.reply:
		return r.data, r.err
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-e.stop.Done():
		return nil, ErrClosed
	}
}

func storageError(err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return fmt.Errorf("%w: %v", ErrStorage, err)
}

func (e *Engine) process(ctx context.Context, v analytics.Event) (data []byte, err error) {
	slot := &e.stripes[stripeIndex(v.DeviceID)]
	select {
	case slot.gate <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	defer func() {
		if err != nil {
			// Never reuse a local snapshot after a failed or ambiguous write.
			slot.id, slot.raw = "", slot.raw[:0]
		}
		<-slot.gate
	}()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var raw []byte
	if slot.id == v.DeviceID {
		raw = slot.raw
	} else {
		raw, err = e.store.GetState(ctx, v.DeviceID)
		if err != nil {
			return nil, storageError(err)
		}
	}
	for attempt := 0; attempt < e.opts.CASRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		st, err := analytics.Decode(raw)
		if err != nil {
			return nil, storageError(err)
		}
		if st.Sequence == ^uint64(0) {
			return nil, storageError(errors.New("sequence overflow"))
		}
		st.Append(v)
		r, err := st.Latest(v.DeviceID)
		if err != nil {
			return nil, err
		}
		data, err := json.Marshal(r)
		if err != nil {
			return nil, err
		}
		var cached []byte
		if e.opts.CacheEnabled {
			cached = data
		}
		if slot.scratch == nil {
			// Allocate at most two bounded buffers per stripe, lazily.
			slot.scratch = make([]byte, 0, analytics.MaxEncodedSize)
		}
		slot.scratch = st.EncodeInto(slot.scratch)
		encoded := slot.scratch
		ok, current, err := e.store.CompareAndSet(ctx, v.DeviceID, raw, encoded, cached, e.opts.CacheTTL)
		if err != nil {
			return nil, storageError(err)
		} // ambiguous network outcomes are never replayed
		if ok {
			// The old committed snapshot is no longer needed once CAS succeeds.
			// Rotate the two distinct buffers without copying or modifying expected.
			slot.id, slot.raw, slot.scratch = v.DeviceID, encoded, slot.raw[:0]
			if e.observer != nil {
				e.observer.Processed(r)
			}
			return data, nil
		}
		// CAS returned the exact state observed during the failed comparison.
		// It is safe to use as an optimistic snapshot: the next CAS revalidates it.
		raw = current
		if e.observer != nil {
			e.observer.Conflict()
		}
		if attempt+1 == e.opts.CASRetries {
			break
		}
		if attempt < 3 {
			runtime.Gosched()
			continue
		}
		// Small bounded backoff to reduce contention for one hot device.
		timer := time.NewTimer(time.Duration(min(attempt, 10)) * 50 * time.Microsecond)
		select {
		case <-timer.C:
			// Another replica may have committed during the wait. Refresh the
			// snapshot before the next attempt rather than retrying stale data.
			raw, err = e.store.GetState(ctx, v.DeviceID)
			if err != nil {
				return nil, storageError(err)
			}
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		}
	}
	return nil, ErrConflict
}

func (e *Engine) Latest(ctx context.Context, id string) ([]byte, error) {
	if !ValidID(id) {
		return nil, ErrInvalid
	}
	if e.opts.CacheEnabled {
		b, err := e.store.GetCache(ctx, id)
		if err != nil {
			return nil, storageError(err)
		}
		hit := len(b) > 0 && json.Valid(b)
		if e.observer != nil {
			e.observer.CacheLookup(hit)
		}
		if hit {
			return b, nil
		}
	}
	raw, err := e.store.GetState(ctx, id)
	if err != nil {
		return nil, storageError(err)
	}
	if len(raw) == 0 {
		return nil, ErrNotFound
	}
	st, err := analytics.Decode(raw)
	if err != nil {
		return nil, storageError(err)
	}
	r, err := st.Latest(id)
	if err != nil {
		return nil, err
	}
	data, err := json.Marshal(r)
	if err != nil {
		return nil, err
	}
	if e.opts.CacheEnabled && ctx.Err() == nil {
		// Best-effort refill: the store compares the complete state atomically.
		// A concurrent writer wins; a failed optional fill does not discard the
		// successfully reconstructed response. Redis records refill errors.
		_ = e.store.FillCacheIfCurrent(ctx, id, raw, data, e.opts.CacheTTL)
	}
	return data, nil
}

func (e *Engine) Ready(ctx context.Context) error {
	if e.stop.Err() != nil {
		return ErrClosed
	}
	if err := e.store.Ping(ctx); err != nil {
		return storageError(err)
	}
	return nil
}
