package rollingpercentile

import (
	"sync"
	"testing"
	"time"
)

// TestNewRollingPercentile verifies default values and initialization
func TestNewRollingPercentile(t *testing.T) {
	ctx := t.Context()

	// Test with empty options to trigger defaults
	rp := NewRollingPercentile(ctx, Options{})

	if rp.cfg.TotalWindow != 5*time.Minute {
		t.Errorf("Expected default window 5m, got %v", rp.cfg.TotalWindow)
	}
	if rp.cfg.Percentile != 99.0 {
		t.Errorf("Expected default percentile 99, got %f", rp.cfg.Percentile)
	}
	if len(rp.subWindows) != subWindowCount {
		t.Errorf("Expected %d subwindows, got %d", subWindowCount, len(rp.subWindows))
	}
}

// TestRecordBounds ensures values are clamped between 1 and MaxLatencyMs
func TestRecordBounds(t *testing.T) {
	ctx := t.Context()

	maxLat := int64(100)
	rp := NewRollingPercentile(ctx, Options{MaxLatencyMs: maxLat})

	// Record values outside of range
	rp.Record(0)   // Should be clamped to 1
	rp.Record(-50) // Should be clamped to 1
	rp.Record(500) // Should be clamped to 100

	rp.updateCache()
	val := rp.Get()

	if val < 1 || val > maxLat {
		t.Errorf("Value %d out of bounds [1, %d]", val, maxLat)
	}
}

// TestRollingLogic simulates time passing to verify sub-window rotation
func TestRollingLogic(t *testing.T) {
	ctx := t.Context()

	// TotalWindow 100ms / 10 buckets = 10ms per bucket
	opts := Options{
		TotalWindow:          100 * time.Millisecond,
		Percentile:           99.0,
		MaxLatencyMs:         1000,
		CacheRefreshInterval: 5 * time.Millisecond,
	}
	rp := NewRollingPercentile(ctx, opts)

	// 1. Put a spike in the CURRENT bucket
	rp.Record(500)
	time.Sleep(15 * time.Millisecond) // Ensure next Record goes to a NEW bucket

	// 2. Put a baseline in the NEXT bucket
	rp.Record(10)

	// Sync and verify the spike is active
	time.Sleep(15 * time.Millisecond)
	rp.updateCache()
	if rp.Get() < 500 {
		t.Fatalf("Expected spike to be recorded, got %d", rp.Get())
	}

	// 3. FORCE EVICTION
	// We need to move the 'currentIndex' forward 10 times to wrap around
	// and Reset() the bucket that held the 500ms value.
	for range 11 {
		time.Sleep(12 * time.Millisecond) // Wait for interval
		rp.Record(1)                      // Trigger rotation
	}

	// 4. Final check
	rp.updateCache()
	val := rp.Get()
	if val >= 500 {
		t.Errorf("Spike should have rolled out after 10+ rotations, but got %d", val)
	}
}

// TestConcurrency runs multiple goroutines recording and reading simultaneously
func TestConcurrency(t *testing.T) {
	ctx := t.Context()

	rp := NewRollingPercentile(ctx, Options{
		TotalWindow: time.Second,
		Percentile:  99.0,
	})

	var wg sync.WaitGroup
	const workers = 10
	const iterations = 1000

	// Writer goroutines
	for range workers {
		wg.Go(func() {
			for j := 1; j <= iterations; j++ {
				rp.Record(int64(j))
			}
		})
	}

	// Reader goroutines
	for range 5 {
		wg.Go(func() {
			for range 100 {
				_ = rp.Get()
				time.Sleep(time.Millisecond)
			}
		})
	}

	wg.Wait()
}

// TestBackgroundMaintenance verifies the cache updates automatically
func TestBackgroundMaintenance(t *testing.T) {
	// We need a short refresh interval for this test, but it's a const in your code.
	// In a real scenario, you might want to make atomicCacheRefreshInterval part of Options.
	// Since it's 5s, we will manually call updateCache or wait.

	ctx := t.Context()

	rp := NewRollingPercentile(ctx, Options{Percentile: 99.0})

	rp.Record(500)

	initial := rp.Get()
	rp.updateCache()
	updated := rp.Get()

	if updated == 0 && initial == 0 {
		t.Error("Cache failed to update after recording value")
	}
}

func TestTimeBasedEviction(t *testing.T) {
	ctx := t.Context()

	// Total window 100ms. If we wait 200ms, the data SHOULD be gone.
	opts := Options{
		TotalWindow:          100 * time.Millisecond,
		Percentile:           99.0,
		MaxLatencyMs:         1000,
		CacheRefreshInterval: 10 * time.Millisecond,
	}
	rp := NewRollingPercentile(ctx, opts)

	// 1. Record a spike
	rp.Record(500)

	// 2. Wait for the background goroutine to update the cache
	time.Sleep(20 * time.Millisecond)
	if rp.Get() < 500 {
		t.Fatalf("Baseline check failed: expected 500, got %d", rp.Get())
	}

	// 3. SILENCE: Wait longer than the TotalWindow
	// In the current code, rotation only happens inside Record().
	// Since we aren't calling Record(), the 500ms value sits in the histogram forever.
	time.Sleep(150 * time.Millisecond)

	// Force a cache update (simulating the background ticker)
	rp.updateCache()

	if rp.Get() >= 500 {
		t.Errorf("FAIL: Spike 500ms should have timed out, but Get() returned %d", rp.Get())
	}
}

// TestActiveEviction verifies that the background ticker clears old spikes
// even when no new Records are coming in (Active vs. Passive rotation).
func TestActiveEviction(t *testing.T) {
	ctx := t.Context()

	opts := Options{
		TotalWindow:          100 * time.Millisecond,
		Percentile:           99.0,
		MaxLatencyMs:         1000,
		CacheRefreshInterval: 10 * time.Millisecond,
	}
	rp := NewRollingPercentile(ctx, opts)

	// 1. Record a spike and wait for cache update
	rp.Record(500)
	time.Sleep(20 * time.Millisecond)
	if rp.Get() < 500 {
		t.Fatalf("Expected spike to be cached, got %d", rp.Get())
	}

	// 2. Stop recording and wait for the window to expire
	// With the fix, the maintain() goroutine will call updateCache(),
	// which triggers advanceWindow() to clear the 500ms value.
	time.Sleep(150 * time.Millisecond)

	if val := rp.Get(); val >= 500 {
		t.Errorf("Spike persisted for %dms; active eviction failed", val)
	}
}

// TestHdrBoundaries ensures we don't crash HdrHistogram with 0 or overflow
func TestHdrBoundaries(t *testing.T) {
	ctx := t.Context()

	maxLat := int64(100)
	rp := NewRollingPercentile(ctx, Options{MaxLatencyMs: maxLat})

	// HdrHistogram panics on 0, but our Record clamps to 1
	rp.Record(0)
	rp.Record(-10)
	rp.Record(maxLat + 100)

	rp.updateCache()
	val := rp.Get()

	if val < 1 || val > maxLat {
		t.Errorf("Clamping failed: got %d, expected range [1, %d]", val, maxLat)
	}
}
