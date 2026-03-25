# rollingpercentile

[rollingpercentile](https://github.com/udhos/rollingpercentile) tracks moving percentiles (like P99) over a rolling time window.

To allow for time-based eviction without high oscillation, we slice the total window into 10 sub-windows. This allows the library to discard the oldest 10% of data at a time, providing a smooth rolling percentile that closely reflects the current performance distribution.

# Synopsis

```golang
import "github.com/udhos/rollingpercentile/rollingpercentile"

ctx, cancel := context.WithCancel(context.Background())
// remember to call cancel to release resources

// Configure a 5-minute rolling P99
opts := rollingpercentile.Options{
    TotalWindow:          5 * time.Minute,
    Percentile:           99.0,
    MaxLatencyMs:         30000,          // Cap at 30s
    CacheRefreshInterval: 5 * time.Second, // Update the Get() result every 5s
}

rp := rollingpercentile.NewRollingPercentile(ctx, opts)

// (...)

// Record a 45ms latency
rp.Record(45)

// (...)

// Get the result
p99 := rp.Get()
fmt.Printf("Current P99: %dms\n", p99)
```
