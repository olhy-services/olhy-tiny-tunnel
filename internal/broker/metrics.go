package broker

import "sync/atomic"

// Metrics holds monotonic counters. Gauges (topics, disk usage, lag) are
// computed from live state when scraped.
type Metrics struct {
	Published      atomic.Uint64
	PublishedBytes atomic.Uint64
	Consumed       atomic.Uint64
	Acked          atomic.Uint64
	Redelivered    atomic.Uint64
	Dropped        atomic.Uint64
	DLQ            atomic.Uint64
	PublishErrors  atomic.Uint64
	ConsumeErrors  atomic.Uint64
	HTTPRequests   atomic.Uint64
}

// MetricsSnapshot is a point-in-time copy of the counters.
type MetricsSnapshot struct {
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

// Snapshot copies the counters.
func (m *Metrics) Snapshot() MetricsSnapshot {
	if m == nil {
		return MetricsSnapshot{}
	}
	return MetricsSnapshot{
		Published:      m.Published.Load(),
		PublishedBytes: m.PublishedBytes.Load(),
		Consumed:       m.Consumed.Load(),
		Acked:          m.Acked.Load(),
		Redelivered:    m.Redelivered.Load(),
		Dropped:        m.Dropped.Load(),
		DLQ:            m.DLQ.Load(),
		PublishErrors:  m.PublishErrors.Load(),
		ConsumeErrors:  m.ConsumeErrors.Load(),
		HTTPRequests:   m.HTTPRequests.Load(),
	}
}

// RecordHTTPRequest increments the HTTP request counter.
func (b *Broker) RecordHTTPRequest() { b.metrics.HTTPRequests.Add(1) }
