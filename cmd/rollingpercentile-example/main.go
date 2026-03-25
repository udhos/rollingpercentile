// Package main is an example program.
package main

import (
	"context"
	"fmt"
	"math/rand"
	"time"

	"github.com/udhos/rollingpercentile/rollingpercentile"
)

func main() {
	// 1. Setup context and tracker
	// We'll use a 30s total window (3s sub-windows) to see changes quickly
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	opts := rollingpercentile.Options{
		TotalWindow:  30 * time.Second,
		Percentile:   99.0,
		MaxLatencyMs: 5000,
	}
	rp := rollingpercentile.NewRollingPercentile(ctx, opts)

	fmt.Printf("Tracking P99 over a %v rolling window...\n", opts.TotalWindow)

	// 2. Start a "Worker" injecting latencies
	go func() {
		for {
			// Simulate base latency (10-50ms)
			latency := int64(rand.Intn(40) + 10)

			// Randomly inject a "spike" (500-1000ms) every ~5% of requests
			if rand.Float64() < 0.05 {
				latency = int64(rand.Intn(500) + 500)
			}

			rp.Record(latency)
			time.Sleep(10 * time.Millisecond) // Simulate 100 RPS
		}
	}()

	// 3. Monitor the results
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	// Run for 40 seconds so we can see the "rolling" effect
	timeout := time.After(40 * time.Second)

	for {
		select {
		case <-ticker.C:
			fmt.Printf("[%s] Current P99 Latency: %dms\n",
				time.Now().Format("15:04:05"),
				rp.Get(),
			)
		case <-timeout:
			fmt.Println("Simulation complete.")
			return
		}
	}
}
