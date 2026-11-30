package engine_test

import (
	"context"
	"fmt"
	"github.com/vkuryndin/metricflow/internal/engine"
	"github.com/vkuryndin/metricflow/internal/teststore"
	"sync/atomic"
	"testing"
	"time"
)

func BenchmarkSubmitMemory(b *testing.B) {
	e := engine.New(teststore.New(), nil, opts(true))
	defer e.Close()
	ctx := context.Background()
	v := ev("a", 40)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := e.Submit(ctx, v); err != nil {
			b.Fatal(err)
		}
	}
}
func BenchmarkLatestMemory(b *testing.B) {
	for _, cache := range []bool{true, false} {
		b.Run(fmt.Sprintf("cache_%t", cache), func(b *testing.B) {
			e := engine.New(teststore.New(), nil, opts(cache))
			defer e.Close()
			ctx := context.Background()
			for i := 0; i < 51; i++ {
				if _, err := e.Submit(ctx, ev("a", 40)); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := e.Latest(ctx, "a"); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkSubmitMemoryParallel(b *testing.B) {
	for _, hot := range []bool{false, true} {
		b.Run(fmt.Sprintf("hot_device_%t", hot), func(b *testing.B) {
			e := engine.New(teststore.New(), nil, engine.Options{Workers: 16, Queue: 2048, CASRetries: 128, CacheEnabled: true, CacheTTL: time.Minute})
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
				v := ev(id, 40)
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
