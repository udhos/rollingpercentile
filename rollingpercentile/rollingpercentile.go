// Package rollingpercentile implements an in-memory percentile tracker.
package rollingpercentile

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/HdrHistogram/hdrhistogram-go"
)

const (
	subWindowCount    = 10
	significantDigits = 3
)

// Options define settings.
type Options struct {
	TotalWindow          time.Duration // The lookback period (default 5min)
	Percentile           float64       // The percentile(default 99.0)
	MaxLatencyMs         int64         // The latency ceiling (default 30000)
	CacheRefreshInterval time.Duration // Output is updated at this pace (default 5s)
}

// RollingPercentile tracks a rolling percentile for a window.
type RollingPercentile struct {
	cfg          Options
	mu           sync.Mutex
	subWindows   []*hdrhistogram.Histogram
	currentIndex int
	interval     time.Duration
	lastRotate   time.Time

	cachedValue atomic.Int64
}

// NewRollingPercentile initializes the tracker and starts the background maintenance.
func NewRollingPercentile(ctx context.Context, opt Options) *RollingPercentile {

	if opt.TotalWindow < 1 {
		opt.TotalWindow = 5 * time.Minute
	}

	if opt.Percentile < 1 {
		opt.Percentile = 99.0
	}

	if opt.MaxLatencyMs < 1 {
		opt.MaxLatencyMs = 30000
	}

	if opt.CacheRefreshInterval == 0 {
		opt.CacheRefreshInterval = 5 * time.Second
	}

	interval := opt.TotalWindow / time.Duration(subWindowCount)
	windows := make([]*hdrhistogram.Histogram, subWindowCount)

	for i := range windows {
		windows[i] = hdrhistogram.New(1, opt.MaxLatencyMs, significantDigits)
	}

	rp := &RollingPercentile{
		cfg:        opt,
		subWindows: windows,
		interval:   interval,
		lastRotate: time.Now(),
	}

	// Prime the cache and start background updater
	rp.updateCache()
	go rp.maintain(ctx)

	return rp
}

// Get returns the most recent calculation.
func (rp *RollingPercentile) Get() int64 {
	return rp.cachedValue.Load()
}

// maintain refreshes the atomic cache periodically.
func (rp *RollingPercentile) maintain(ctx context.Context) {
	ticker := time.NewTicker(rp.cfg.CacheRefreshInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			rp.updateCache()
		case <-ctx.Done():
			return
		}
	}
}

// advanceWindow moves the currentIndex and resets buckets based on elapsed time.
// Must be called while holding rp.mu
func (rp *RollingPercentile) advanceWindow() {
	now := time.Now()
	elapsed := now.Sub(rp.lastRotate)

	if elapsed < rp.interval {
		return
	}

	// Determine how many buckets we need to skip
	// If it's been a long time, we might need to reset ALL buckets
	ticks := min(int(elapsed/rp.interval), subWindowCount)

	for i := 0; i < ticks; i++ {
		rp.currentIndex = (rp.currentIndex + 1) % subWindowCount
		rp.subWindows[rp.currentIndex].Reset()
	}

	rp.lastRotate = now
}

// Record captures a latency value.
func (rp *RollingPercentile) Record(ms int64) {
	if ms > rp.cfg.MaxLatencyMs {
		ms = rp.cfg.MaxLatencyMs
	} else if ms < 1 {
		ms = 1
	}

	rp.mu.Lock()
	rp.advanceWindow() // Move the window before recording
	_ = rp.subWindows[rp.currentIndex].RecordValue(ms)
	rp.mu.Unlock()
}

func (rp *RollingPercentile) updateCache() {
	merged := hdrhistogram.New(1, rp.cfg.MaxLatencyMs, significantDigits)

	rp.mu.Lock()
	rp.advanceWindow() // Crucial: Advance the window even if no Records happen
	for _, h := range rp.subWindows {
		merged.Merge(h)
	}
	rp.mu.Unlock()

	rp.cachedValue.Store(merged.ValueAtQuantile(rp.cfg.Percentile))
}
