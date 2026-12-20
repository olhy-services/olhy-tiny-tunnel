package broker

import (
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/olhy-services/olhy-tiny-tunnel/internal/logstore"
)

// TopicMeta is the persisted configuration of a topic.
type TopicMeta struct {
	Name           string    `json:"name"`
	Partitions     int       `json:"partitions"`
	RetentionMs    int64     `json:"retention_ms"`
	RetentionBytes int64     `json:"retention_bytes"`
	SegmentBytes   int64     `json:"segment_bytes"`
	CreatedAt      time.Time `json:"created_at"`
}

// TopicOptions are used when creating a topic. Zero values inherit the broker
// defaults.
type TopicOptions struct {
	Partitions     int
	RetentionMs    *int64
	RetentionBytes *int64
	SegmentBytes   *int64
}

// PublishMessage is a single message to append.
type PublishMessage struct {
	Partition *int
	Key       []byte
	Value     []byte
	Headers   []logstore.Header
	Timestamp time.Time
	// MsgID deduplicates publishes inside the configured window. It is
	// persisted as the reserved x-msg-id header.
	MsgID string
}

// PublishResult identifies where a message was stored. Deduped is true when the
// broker recognised the msg_id and returned the original location instead of
// appending a second copy.
type PublishResult struct {
	Partition int   `json:"partition"`
	Offset    int64 `json:"offset"`
	Deduped   bool  `json:"deduped,omitempty"`
}

// PartitionStats is a snapshot of one partition.
type PartitionStats struct {
	Partition int `json:"partition"`
	logstore.Stats
}

// TopicStats is a snapshot of a topic.
type TopicStats struct {
	Meta       TopicMeta        `json:"meta"`
	Messages   int64            `json:"messages"`
	Bytes      int64            `json:"bytes"`
	Partitions []PartitionStats `json:"partitions"`
	Groups     int              `json:"groups"`
	DLQ        string           `json:"dlq,omitempty"`
}

type topic struct {
	b    *Broker
	meta TopicMeta
	dir  string
	logs []*logstore.Log
	dlq  *topic

	mu  sync.RWMutex
	rr  atomic.Uint64
	del bool

	// syncFailureLogged keeps a stuck fsync from being logged every tick.
	syncFailureLogged atomic.Bool
}

func topicDir(dataDir, name string) string {
	return filepath.Join(dataDir, "topics", name)
}

func newTopic(b *Broker, meta TopicMeta) (*topic, error) {
	dir := topicDir(b.cfg.DataDir, meta.Name)
	if err := os.MkdirAll(filepath.Join(dir, "partitions"), 0o750); err != nil {
		return nil, err
	}
	t := &topic{b: b, meta: meta, dir: dir}
	if err := t.openLogs(); err != nil {
		return nil, err
	}
	if err := t.saveMeta(); err != nil {
		_ = t.close()
		return nil, err
	}
	return t, nil
}

func openTopic(b *Broker, dir string) (*topic, error) {
	raw, err := os.ReadFile(filepath.Join(dir, "topic.json"))
	if err != nil {
		return nil, err
	}
	var meta TopicMeta
	if err := json.Unmarshal(raw, &meta); err != nil {
		return nil, fmt.Errorf("parse topic meta in %s: %w", dir, err)
	}
	if err := ValidateTopicName(meta.Name); err != nil {
		return nil, err
	}
	if meta.Partitions < 1 {
		return nil, fmt.Errorf("topic %s has invalid partition count", meta.Name)
	}
	t := &topic{b: b, meta: meta, dir: dir}
	if err := t.openLogs(); err != nil {
		return nil, err
	}
	return t, nil
}

func (t *topic) openLogs() error {
	logs := make([]*logstore.Log, 0, t.meta.Partitions)
	for i := 0; i < t.meta.Partitions; i++ {
		dir := filepath.Join(t.dir, "partitions", fmt.Sprintf("%d", i))
		l, err := logstore.Open(dir, logstore.Options{
			SegmentBytes:       t.meta.SegmentBytes,
			IndexIntervalBytes: 4 << 10,
			RetentionMs:        t.meta.RetentionMs,
			RetentionBytes:     t.meta.RetentionBytes,
			MaxRecordBytes:     int64(t.b.cfg.MaxMessageBytes),
		})
		if err != nil {
			for _, opened := range logs {
				_ = opened.Close()
			}
			return fmt.Errorf("open topic %s partition %d: %w", t.meta.Name, i, err)
		}
		logs = append(logs, l)
	}
	t.logs = logs
	return nil
}

func (t *topic) saveMeta() error {
	raw, err := json.MarshalIndent(t.meta, "", "  ")
	if err != nil {
		return err
	}
	tmp := filepath.Join(t.dir, "topic.json.tmp")
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, filepath.Join(t.dir, "topic.json"))
}

// Publish appends messages, choosing a partition from the explicit value, the
// message key hash or a round-robin counter.
func (t *topic) Publish(msgs []PublishMessage) ([]PublishResult, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.del {
		return nil, ErrNotFound
	}
	logs := t.logs
	n := len(logs)
	if n == 0 {
		return nil, ErrNotFound
	}

	type batch struct {
		recs []logstore.Record
		idx  []int
	}
	batches := make(map[int]*batch, n)
	results := make([]PublishResult, len(msgs))

	for i, msg := range msgs {
		var p int
		switch {
		case msg.Partition != nil:
			p = *msg.Partition
			if p < 0 || p >= n {
				return nil, fmt.Errorf("%w: partition %d out of range", ErrInvalid, p)
			}
		case msg.Key != nil:
			h := fnv.New32a()
			_, _ = h.Write(msg.Key)
			p = int(h.Sum32() % uint32(n))
		default:
			p = int((t.rr.Add(1) - 1) % uint64(n))
		}
		// The reserved header is never taken from the caller: it is written
		// from MsgID, or dropped when the message has no id.
		rec := logstore.Record{
			Timestamp: msg.Timestamp,
			Key:       msg.Key,
			Value:     msg.Value,
			Headers:   withMsgID(msg.Headers, msg.MsgID),
		}
		if size := logstore.RecordSize(&rec); size > int64(t.b.cfg.MaxMessageBytes) {
			return nil, fmt.Errorf("%w: message is %d bytes, max is %d", ErrInvalid, size, t.b.cfg.MaxMessageBytes)
		}
		b := batches[p]
		if b == nil {
			b = &batch{}
			batches[p] = b
		}
		b.recs = append(b.recs, rec)
		b.idx = append(b.idx, i)
	}

	partitions := make([]int, 0, len(batches))
	for p := range batches {
		partitions = append(partitions, p)
	}
	sort.Ints(partitions)

	var publishedBytes int64
	ends := make(map[int]int64, len(partitions))
	for _, p := range partitions {
		b := batches[p]
		offsets, err := logs[p].Append(b.recs, false)
		if err != nil {
			return results, err
		}
		for j, idx := range b.idx {
			results[idx] = PublishResult{Partition: p, Offset: offsets[j]}
			publishedBytes += logstore.RecordSize(&b.recs[j])
		}
		ends[p] = offsets[len(offsets)-1] + 1
	}
	// fsync=always: the partitions touched by this request are flushed in
	// parallel, and each flush is shared with concurrent requests.
	if t.b.cfg.Fsync == "always" {
		if err := syncPartitions(logs, ends); err != nil {
			return results, err
		}
	}

	t.b.metrics.Published.Add(uint64(len(msgs)))
	if publishedBytes > 0 {
		t.b.metrics.PublishedBytes.Add(uint64(publishedBytes))
	}
	return results, nil
}

// Read is used by the admin UI and debugging tools.
func (t *topic) Read(partition int, offset int64, limit int, maxBytes int64) ([]logstore.Record, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.del {
		return nil, ErrNotFound
	}
	if partition < 0 || partition >= len(t.logs) {
		return nil, fmt.Errorf("%w: partition %d out of range", ErrInvalid, partition)
	}
	return t.logs[partition].Read(offset, limit, maxBytes)
}

func (t *topic) stats(groups int) TopicStats {
	t.mu.RLock()
	defer t.mu.RUnlock()
	st := TopicStats{Meta: t.meta, Partitions: make([]PartitionStats, 0, len(t.logs)), Groups: groups}
	for i, l := range t.logs {
		ls := l.Stats()
		st.Messages += ls.Messages
		st.Bytes += ls.Bytes
		st.Partitions = append(st.Partitions, PartitionStats{Partition: i, Stats: ls})
	}
	if t.dlq != nil {
		st.DLQ = t.dlq.meta.Name
	}
	return st
}

// UpdateRetention changes the retention policy at runtime.
func (t *topic) UpdateRetention(ms *int64, bytes *int64) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.del {
		return ErrNotFound
	}
	if ms != nil {
		if *ms < 0 {
			return fmt.Errorf("%w: retention_ms cannot be negative", ErrInvalid)
		}
		t.meta.RetentionMs = *ms
	}
	if bytes != nil {
		if *bytes < 0 {
			return fmt.Errorf("%w: retention_bytes cannot be negative", ErrInvalid)
		}
		t.meta.RetentionBytes = *bytes
	}
	if err := t.saveMeta(); err != nil {
		return err
	}
	now := time.Now()
	for _, l := range t.logs {
		l.EnforceRetention(now)
	}
	return nil
}

func (t *topic) purge() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.del {
		return ErrNotFound
	}
	for _, l := range t.logs {
		if err := l.Purge(); err != nil {
			return err
		}
	}
	return nil
}

func (t *topic) enforceRetention(now time.Time) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	for _, l := range t.logs {
		l.EnforceRetention(now)
	}
}

func syncPartitions(logs []*logstore.Log, ends map[int]int64) error {
	if len(ends) == 1 {
		for p, end := range ends {
			return logs[p].SyncThrough(end)
		}
	}
	errs := make(chan error, len(ends))
	for p, end := range ends {
		go func(l *logstore.Log, end int64) { errs <- l.SyncThrough(end) }(logs[p], end)
	}
	var first error
	for range ends {
		if err := <-errs; err != nil && first == nil {
			first = err
		}
	}
	return first
}

// sync flushes every partition and returns the first error, so the periodic
// flush of fsync=interval can report it instead of losing it.
func (t *topic) sync() error {
	t.mu.RLock()
	defer t.mu.RUnlock()
	var first error
	for _, l := range t.logs {
		if err := l.Sync(); err != nil && !errors.Is(err, logstore.ErrClosed) && first == nil {
			first = err
		}
	}
	return first
}

func (t *topic) close() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.del {
		return nil
	}
	t.del = true
	var first error
	for _, l := range t.logs {
		if err := l.Close(); err != nil && first == nil {
			first = err
		}
	}
	return first
}

func (t *topic) delete() error {
	t.mu.Lock()
	if !t.del {
		t.del = true
		for _, l := range t.logs {
			_ = l.Close()
		}
	}
	t.mu.Unlock()
	return os.RemoveAll(t.dir)
}
