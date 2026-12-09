package broker

import (
	"sync/atomic"
	"time"
)

// HTTPDurationBuckets are the upper bounds (in seconds) of the Prometheus
// histogram. They are fixed so the hot path stays allocation free.
var HTTPDurationBuckets = [...]float64{
	0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1,
	0.25, 0.5, 1, 2.5, 5, 10,
}

func (m *Metrics) observeHTTP(d time.Duration) {
	secs := d.Seconds()
	for i, le := range HTTPDurationBuckets {
		if secs <= le {
			m.HTTPDuration.Buckets[i].Add(1)
		}
	}
	m.HTTPDuration.SumNs.Add(uint64(max(d.Nanoseconds(), 0)))
	m.HTTPDuration.Count.Add(1)
}

// Metrics holds monotonic counters. Gauges (topics, disk usage, lag) are
// computed from live state when scraped.
type Metrics struct {
	Published      atomic.Uint64
	PublishedBytes atomic.Uint64
	Deduped        atomic.Uint64
	Consumed       atomic.Uint64
	Acked          atomic.Uint64
	Redelivered    atomic.Uint64
	Dropped        atomic.Uint64
	DLQ            atomic.Uint64
	PublishErrors  atomic.Uint64
	ConsumeErrors  atomic.Uint64
	HTTPRequests   atomic.Uint64

	HTTPDuration       httpDuration
	WSConnections      atomic.Int64
	WSConnectionsTotal atomic.Uint64
	WSSlowConsumers    atomic.Uint64
}

type httpDuration struct {
	Buckets [len(HTTPDurationBuckets)]atomic.Uint64
	SumNs   atomic.Uint64
	Count   atomic.Uint64
}

// HistogramSnapshot is a copy of a fixed-bucket histogram.
type HistogramSnapshot struct {
	// Buckets holds cumulative counts aligned with HTTPDurationBuckets.
	Buckets []uint64
	Sum     float64
	Count   uint64
}

// MetricsSnapshot is a point-in-time copy of the counters.
type MetricsSnapshot struct {
	Published          uint64            `json:"published_total"`
	PublishedBytes     uint64            `json:"published_bytes_total"`
	Deduped            uint64            `json:"deduped_total"`
	Consumed           uint64            `json:"consumed_total"`
	Acked              uint64            `json:"acked_total"`
	Redelivered        uint64            `json:"redelivered_total"`
	Dropped            uint64            `json:"dropped_total"`
	DLQ                uint64            `json:"dlq_total"`
	PublishErrors      uint64            `json:"publish_errors_total"`
	ConsumeErrors      uint64            `json:"consume_errors_total"`
	HTTPRequests       uint64            `json:"http_requests_total"`
	WSConnections      int64             `json:"ws_connections"`
	WSConnectionsTotal uint64            `json:"ws_connections_total"`
	WSSlowConsumers    uint64            `json:"ws_slow_consumers_total"`
	HTTPDuration       HistogramSnapshot `json:"-"`
}

// Snapshot copies the counters.
func (m *Metrics) Snapshot() MetricsSnapshot {
	if m == nil {
		return MetricsSnapshot{}
	}
	hist := HistogramSnapshot{
		Buckets: make([]uint64, len(HTTPDurationBuckets)),
		Sum:     float64(m.HTTPDuration.SumNs.Load()) / float64(time.Second),
		Count:   m.HTTPDuration.Count.Load(),
	}
	for i := range HTTPDurationBuckets {
		hist.Buckets[i] = m.HTTPDuration.Buckets[i].Load()
	}
	return MetricsSnapshot{
		Published:          m.Published.Load(),
		PublishedBytes:     m.PublishedBytes.Load(),
		Deduped:            m.Deduped.Load(),
		Consumed:           m.Consumed.Load(),
		Acked:              m.Acked.Load(),
		Redelivered:        m.Redelivered.Load(),
		Dropped:            m.Dropped.Load(),
		DLQ:                m.DLQ.Load(),
		PublishErrors:      m.PublishErrors.Load(),
		ConsumeErrors:      m.ConsumeErrors.Load(),
		HTTPRequests:       m.HTTPRequests.Load(),
		WSConnections:      m.WSConnections.Load(),
		WSConnectionsTotal: m.WSConnectionsTotal.Load(),
		WSSlowConsumers:    m.WSSlowConsumers.Load(),
		HTTPDuration:       hist,
	}
}

// ObserveHTTP records one HTTP request in the request counter and the duration
// histogram.
func (b *Broker) ObserveHTTP(d time.Duration) {
	b.metrics.HTTPRequests.Add(1)
	b.metrics.observeHTTP(d)
}

// WSOpened tracks one live WebSocket consumer.
func (b *Broker) WSOpened() {
	b.metrics.WSConnections.Add(1)
	b.metrics.WSConnectionsTotal.Add(1)
}

// WSClosed releases one live WebSocket consumer.
func (b *Broker) WSClosed() { b.metrics.WSConnections.Add(-1) }

// RecordWSSlowConsumer counts a WebSocket dropped because the client could not
// keep up with the delivery rate.
func (b *Broker) RecordWSSlowConsumer() { b.metrics.WSSlowConsumers.Add(1) }
