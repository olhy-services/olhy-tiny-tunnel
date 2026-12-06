// Package telemetry keeps a short, in-memory history of broker activity for the
// embedded console.
//
// There is no background ticker: a sample is recorded when a client reads the
// snapshot and at least Interval has elapsed since the previous one. The cost of
// telemetry is therefore proportional to how often someone looks, and an idle
// broker does no extra work.
package telemetry

import (
	"sync"
	"time"
)

const (
	defaultInterval = 5 * time.Second
	defaultCapacity = 180 // 15 minutes at the default interval
)

// latencyBuckets are the upper bounds of the HTTP latency histogram, in
// milliseconds. The last bucket is implicit (+Inf).
var latencyBuckets = []float64{1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000}

// Counters mirrors the broker's monotonic counters. Values are cumulative since
// process start; rates are derived from consecutive samples.
type Counters struct {
	Published      uint64 `json:"published_total"`
	PublishedBytes uint64 `json:"published_bytes_total"`
	Consumed       uint64 `json:"consumed_total"`
	Acked          uint64 `json:"acked_total"`
	Redelivered    uint64 `json:"redelivered_total"`
	Dropped        uint64 `json:"dropped_total"`
	DLQ            uint64 `json:"dlq_total"`
	PublishErrors  uint64 `json:"publish_errors_total"`
	ConsumeErrors  uint64 `json:"consume_errors_total"`
	HTTPRequests   uint64 `json:"http_requests_total"`
}

// Gauges are point-in-time values, not counters.
type Gauges struct {
	Topics     int   `json:"topics"`
	Partitions int   `json:"partitions"`
	Groups     int   `json:"groups"`
	Messages   int64 `json:"messages"`
	Bytes      int64 `json:"bytes"`
}

// Rates are per-second deltas between the two most recent samples. They are zero
// until two samples exist.
type Rates struct {
	PublishedPerSecond float64 `json:"published_per_second"`
	ConsumedPerSecond  float64 `json:"consumed_per_second"`
	BytesPerSecond     float64 `json:"bytes_per_second"`
	HTTPPerSecond      float64 `json:"http_per_second"`
}

// Sample is one point of the retained series.
type Sample struct {
	Time               time.Time `json:"time"`
	PublishedPerSecond float64   `json:"published_per_second"`
	ConsumedPerSecond  float64   `json:"consumed_per_second"`
	BytesPerSecond     float64   `json:"bytes_per_second"`
	HTTPPerSecond      float64   `json:"http_per_second"`
}

// HTTPStats summarises request latency over the retained window. Quantiles are
// interpolated inside the fixed histogram bucket that contains them.
type HTTPStats struct {
	Requests      uint64  `json:"requests"`
	RequestsTotal uint64  `json:"requests_total"`
	P50MS         float64 `json:"p50_ms"`
	P95MS         float64 `json:"p95_ms"`
	P99MS         float64 `json:"p99_ms"`
	WindowSeconds float64 `json:"window_seconds"`
}

// DiskInfo reports free space on the data volume. Available is false when the
// platform or path cannot be inspected; the fields are then zero.
type DiskInfo struct {
	Path        string  `json:"path"`
	TotalBytes  uint64  `json:"total_bytes"`
	FreeBytes   uint64  `json:"free_bytes"`
	UsedBytes   uint64  `json:"used_bytes"`
	UsedPercent float64 `json:"used_percent"`
	Available   bool    `json:"available"`
}

// Payload is the body of GET /v1/telemetry.
type Payload struct {
	GeneratedAt     time.Time `json:"generated_at"`
	IntervalSeconds float64   `json:"interval_seconds"`
	WindowSeconds   float64   `json:"window_seconds"`
	Samples         []Sample  `json:"samples"`
	Counters        Counters  `json:"counters"`
	Gauges          Gauges    `json:"gauges"`
	Rates           Rates     `json:"rates"`
	HTTP            HTTPStats `json:"http"`
	Disk            DiskInfo  `json:"disk"`
}

// Options configures a Sampler. All fields except Dir have safe defaults.
type Options struct {
	Dir      string
	Interval time.Duration
	Capacity int
	// Now is injectable for tests; defaults to time.Now.
	Now func() time.Time
	// Counters and Gauges read the live broker state. They may be called on
	// every snapshot, outside the sampler lock.
	Counters func() Counters
	Gauges   func() Gauges
}

type point struct {
	at         time.Time
	counters   Counters
	httpCounts []uint64
	httpTotal  uint64
}

type histogram struct {
	counts []uint64 // len(latencyBuckets)+1
	total  uint64
}

func newHistogram() histogram {
	return histogram{counts: make([]uint64, len(latencyBuckets)+1)}
}

func (h *histogram) observe(ms float64) {
	if ms < 0 {
		ms = 0
	}
	idx := len(latencyBuckets) // +Inf
	for i, bound := range latencyBuckets {
		if ms <= bound {
			idx = i
			break
		}
	}
	h.counts[idx]++
	h.total++
}

func (h *histogram) snapshot() []uint64 {
	out := make([]uint64, len(h.counts))
	copy(out, h.counts)
	return out
}

// Sampler holds the ring buffer and the latency histogram.
type Sampler struct {
	opts   Options
	mu     sync.Mutex
	hist   histogram
	points []point
}

// New builds a Sampler. A nil Now, Interval, Capacity, Counters or Gauges is
// replaced by the default behaviour.
func New(opts Options) *Sampler {
	if opts.Interval <= 0 {
		opts.Interval = defaultInterval
	}
	if opts.Capacity <= 0 {
		opts.Capacity = defaultCapacity
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.Counters == nil {
		opts.Counters = func() Counters { return Counters{} }
	}
	if opts.Gauges == nil {
		opts.Gauges = func() Gauges { return Gauges{} }
	}
	return &Sampler{opts: opts, hist: newHistogram()}
}

// ObserveHTTP records one HTTP request duration in the latency histogram.
func (s *Sampler) ObserveHTTP(d time.Duration) {
	if d < 0 {
		d = 0
	}
	ms := float64(d) / float64(time.Millisecond)
	s.mu.Lock()
	s.hist.observe(ms)
	s.mu.Unlock()
}

// Snapshot records a sample if the interval has elapsed and returns the retained
// window plus the current counters and gauges.
func (s *Sampler) Snapshot() Payload {
	now := s.opts.Now()

	s.mu.Lock()
	due := len(s.points) == 0 ||
		now.Before(s.points[len(s.points)-1].at) ||
		now.Sub(s.points[len(s.points)-1].at) >= s.opts.Interval
	if due {
		s.points = append(s.points, point{
			at:         now,
			counters:   s.opts.Counters(),
			httpCounts: s.hist.snapshot(),
			httpTotal:  s.hist.total,
		})
		if len(s.points) > s.opts.Capacity {
			s.points = append([]point(nil), s.points[len(s.points)-s.opts.Capacity:]...)
		}
	}
	points := append([]point(nil), s.points...)
	liveCounts := s.hist.snapshot()
	liveTotal := s.hist.total
	s.mu.Unlock()

	payload := Payload{
		GeneratedAt:     now,
		IntervalSeconds: s.opts.Interval.Seconds(),
		Samples:         make([]Sample, 0, len(points)),
		Counters:        s.opts.Counters(),
		Gauges:          s.opts.Gauges(),
		Disk:            diskUsage(s.opts.Dir),
	}
	if len(points) == 0 {
		return payload
	}

	payload.WindowSeconds = now.Sub(points[0].at).Seconds()
	for i, p := range points {
		sample := Sample{Time: p.at}
		if i > 0 {
			sample.PublishedPerSecond, sample.ConsumedPerSecond, sample.BytesPerSecond, sample.HTTPPerSecond =
				ratesBetween(points[i-1], p)
		}
		payload.Samples = append(payload.Samples, sample)
	}
	if n := len(points); n >= 2 {
		payload.Rates.PublishedPerSecond, payload.Rates.ConsumedPerSecond,
			payload.Rates.BytesPerSecond, payload.Rates.HTTPPerSecond = ratesBetween(points[n-2], points[n-1])
	}

	windowCounts := deltaCounts(points[0].httpCounts, liveCounts)
	windowTotal := liveTotal - points[0].httpTotal
	payload.HTTP = HTTPStats{
		Requests:      windowTotal,
		RequestsTotal: liveTotal,
		P50MS:         quantile(windowCounts, windowTotal, 0.50),
		P95MS:         quantile(windowCounts, windowTotal, 0.95),
		P99MS:         quantile(windowCounts, windowTotal, 0.99),
		WindowSeconds: payload.WindowSeconds,
	}
	return payload
}

func ratesBetween(prev, cur point) (published, consumed, bytes, http float64) {
	dt := cur.at.Sub(prev.at).Seconds()
	if dt <= 0 {
		return 0, 0, 0, 0
	}
	return float64(cur.counters.Published-prev.counters.Published) / dt,
		float64(cur.counters.Consumed-prev.counters.Consumed) / dt,
		float64(cur.counters.PublishedBytes-prev.counters.PublishedBytes) / dt,
		float64(cur.counters.HTTPRequests-prev.counters.HTTPRequests) / dt
}

func deltaCounts(prev, cur []uint64) []uint64 {
	out := make([]uint64, len(cur))
	for i := range cur {
		if i < len(prev) && cur[i] >= prev[i] {
			out[i] = cur[i] - prev[i]
		} else {
			out[i] = cur[i]
		}
	}
	return out
}

func quantile(counts []uint64, total uint64, q float64) float64 {
	if total == 0 {
		return 0
	}
	target := q * float64(total)
	var cum uint64
	for i, c := range counts {
		prev := cum
		cum += c
		if float64(cum) < target || c == 0 {
			continue
		}
		if i >= len(latencyBuckets) {
			return latencyBuckets[len(latencyBuckets)-1]
		}
		low := 0.0
		if i > 0 {
			low = latencyBuckets[i-1]
		}
		high := latencyBuckets[i]
		frac := (target - float64(prev)) / float64(c)
		if frac < 0 {
			frac = 0
		} else if frac > 1 {
			frac = 1
		}
		return low + (high-low)*frac
	}
	return latencyBuckets[len(latencyBuckets)-1]
}
