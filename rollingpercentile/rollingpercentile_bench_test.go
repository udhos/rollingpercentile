package rollingpercentile

import (
	"context"
	"math/rand"
	"testing"
	"time"
)

/*
go test -bench=. -benchmem ./...
?   	github.com/udhos/rollingpercentile/cmd/rollingpercentile-example	[no test files]
goos: linux
goarch: amd64
pkg: github.com/udhos/rollingpercentile/rollingpercentile
cpu: 13th Gen Intel(R) Core(TM) i7-1360P
BenchmarkRollingPercentile_Record-16    	 3701050	       327.7 ns/op	       0 B/op	       0 allocs/op
BenchmarkRollingPercentile_Get-16       	1000000000	         0.07632 ns/op	       0 B/op	       0 allocs/op
PASS
ok  	github.com/udhos/rollingpercentile/rollingpercentile	2.095s
*/

// go test -bench=. -benchmem ./...
func BenchmarkRollingPercentile_Record(b *testing.B) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	opts := Options{
		TotalWindow:          5 * time.Minute,
		Percentile:           99.0,
		MaxLatencyMs:         5000,
		CacheRefreshInterval: 5 * time.Second,
	}
	rp := NewRollingPercentile(ctx, opts)

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			// Simulate recording a random latency between 1 and 500ms
			rp.Record(int64(rand.Intn(500) + 1))
		}
	})
}

// go test -bench=. -benchmem ./...
func BenchmarkRollingPercentile_Get(b *testing.B) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	rp := NewRollingPercentile(ctx, Options{})
	rp.Record(100)

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			// This should be extremely fast as it's just an atomic load
			_ = rp.Get()
		}
	})
}
