package telemetry

import (
	"math"
	"testing"
	"time"
)

type clock struct{ at time.Time }

func (c *clock) now() time.Time          { return c.at }
func (c *clock) advance(d time.Duration) { c.at = c.at.Add(d) }

func TestSnapshotSamplesOnInterval(t *testing.T) {
	clk := &clock{at: time.Unix(1_700_000_000, 0)}
	counters := Counters{}
	s := New(Options{
		Dir:      t.TempDir(),
		Interval: 5 * time.Second,
		Capacity: 10,
		Now:      clk.now,
		Counters: func() Counters { return counters },
		Gauges:   func() Gauges { return Gauges{Topics: 1} },
	})

	first := s.Snapshot()
	if len(first.Samples) != 1 {
		t.Fatalf("first snapshot samples = %d, want 1", len(first.Samples))
	}
	if first.Rates.PublishedPerSecond != 0 {
		t.Fatalf("first rates = %+v, want zero", first.Rates)
	}

	counters.Published = 10
	counters.Consumed = 4
	counters.PublishedBytes = 500
	counters.HTTPRequests = 3
	clk.advance(2 * time.Second)
	tooSoon := s.Snapshot()
	if len(tooSoon.Samples) != 1 {
		t.Fatalf("2s snapshot samples = %d, want 1", len(tooSoon.Samples))
	}

	clk.advance(3 * time.Second)
	sampled := s.Snapshot()
	if len(sampled.Samples) != 2 {
		t.Fatalf("5s snapshot samples = %d, want 2", len(sampled.Samples))
	}
	if got := sampled.Rates.PublishedPerSecond; got != 2 {
		t.Fatalf("published rate = %v, want 2", got)
	}
	if got := sampled.Rates.ConsumedPerSecond; got != 0.8 {
		t.Fatalf("consumed rate = %v, want 0.8", got)
	}
	if got := sampled.Rates.BytesPerSecond; got != 100 {
		t.Fatalf("bytes rate = %v, want 100", got)
	}
	if got := sampled.Rates.HTTPPerSecond; got != 0.6 {
		t.Fatalf("http rate = %v, want 0.6", got)
	}
	if sampled.Gauges.Topics != 1 {
		t.Fatalf("gauges = %+v", sampled.Gauges)
	}
}

func TestSnapshotRingCapacity(t *testing.T) {
	clk := &clock{at: time.Unix(1_700_000_000, 0)}
	s := New(Options{
		Interval: 5 * time.Second,
		Capacity: 3,
		Now:      clk.now,
	})
	for i := 0; i < 6; i++ {
		s.Snapshot()
		clk.advance(5 * time.Second)
	}
	got := s.Snapshot()
	if len(got.Samples) != 3 {
		t.Fatalf("samples = %d, want capacity 3", len(got.Samples))
	}
}

func TestQuantileInterpolation(t *testing.T) {
	// All observations in the bucket bounded by 5ms (index 2).
	counts := make([]uint64, len(latencyBuckets)+1)
	counts[2] = 100
	if got := quantile(counts, 100, 0.50); math.Abs(got-3.5) > 0.001 {
		t.Fatalf("p50 = %v, want 3.5", got)
	}
	if got := quantile(counts, 100, 0.95); math.Abs(got-4.85) > 0.001 {
		t.Fatalf("p95 = %v, want 4.85", got)
	}
	if got := quantile(counts, 100, 0.99); math.Abs(got-4.97) > 0.001 {
		t.Fatalf("p99 = %v, want 4.97", got)
	}
	// Observations beyond the last bound fall in the implicit +Inf bucket.
	counts = make([]uint64, len(latencyBuckets)+1)
	counts[len(latencyBuckets)] = 5
	if got := quantile(counts, 5, 0.95); got != latencyBuckets[len(latencyBuckets)-1] {
		t.Fatalf("+Inf quantile = %v", got)
	}
	if got := quantile(nil, 0, 0.95); got != 0 {
		t.Fatalf("empty quantile = %v, want 0", got)
	}
}

func TestHistogramWindowExcludesRequestsBeforeFirstSample(t *testing.T) {
	clk := &clock{at: time.Unix(1_700_000_000, 0)}
	s := New(Options{Interval: 5 * time.Second, Now: clk.now})
	s.ObserveHTTP(2 * time.Millisecond) // before the first sample
	s.Snapshot()
	clk.advance(5 * time.Second)
	s.ObserveHTTP(80 * time.Millisecond) // inside the window
	p := s.Snapshot()
	if p.HTTP.Requests != 1 {
		t.Fatalf("window requests = %d, want 1", p.HTTP.Requests)
	}
	if p.HTTP.RequestsTotal != 2 {
		t.Fatalf("total requests = %d, want 2", p.HTTP.RequestsTotal)
	}
	// 80ms falls in the (60,100] bucket; interpolation stays inside it.
	if p.HTTP.P95MS <= 60 || p.HTTP.P95MS > 100 {
		t.Fatalf("window p95 = %v, want within (60,100]", p.HTTP.P95MS)
	}
}

func TestDiskUsageCurrentDirectory(t *testing.T) {
	info := diskUsage(t.TempDir())
	if !info.Available {
		t.Skip("statfs unavailable on this platform")
	}
	if info.TotalBytes == 0 || info.FreeBytes > info.TotalBytes {
		t.Fatalf("inconsistent disk info: %+v", info)
	}
	if info.UsedPercent < 0 || info.UsedPercent > 100 {
		t.Fatalf("used percent out of range: %+v", info)
	}
}
