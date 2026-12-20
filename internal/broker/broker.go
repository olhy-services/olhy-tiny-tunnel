// Package broker coordinates topics, partition logs and consumer groups.
package broker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/olhy-services/olhy-tiny-tunnel/internal/config"
	"github.com/olhy-services/olhy-tiny-tunnel/internal/logstore"
)

var (
	// ErrNotFound is returned when a topic or group does not exist.
	ErrNotFound = errors.New("broker: not found")
	// ErrExists is returned when creating a resource that already exists.
	ErrExists = errors.New("broker: already exists")
	// ErrInvalid is returned for invalid input.
	ErrInvalid = errors.New("broker: invalid argument")
	// ErrClosed is returned after the broker has shut down.
	ErrClosed = errors.New("broker: closed")
	// ErrDataDirLocked means another process already holds the data directory.
	ErrDataDirLocked = errors.New("broker: data directory is in use by another process")
)

// Broker owns all topics, logs and consumer groups.
type Broker struct {
	lock    *os.File // exclusive flock on <data-dir>/LOCK, held until Close
	cfg     config.Config
	logger  *slog.Logger
	metrics *Metrics
	dedupe  *dedupeCache

	mu     sync.RWMutex
	topics map[string]*topic
	groups map[string]*consumerGroup
	closed bool
	start  time.Time

	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// New opens the broker data directory and starts background maintenance.
func New(cfg config.Config, logger *slog.Logger) (*Broker, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if logger == nil {
		logger = slog.Default()
	}
	for _, dir := range []string{cfg.DataDir, filepath.Join(cfg.DataDir, "topics"), filepath.Join(cfg.DataDir, "groups")} {
		if err := os.MkdirAll(dir, 0o750); err != nil {
			return nil, err
		}
	}
	lock, err := lockDataDir(cfg.DataDir)
	if err != nil {
		return nil, err
	}
	b := &Broker{
		lock:    lock,
		cfg:     cfg,
		logger:  logger,
		metrics: &Metrics{},
		dedupe:  newDedupeCache(cfg.DedupeWindow),
		topics:  map[string]*topic{},
		groups:  map[string]*consumerGroup{},
		start:   time.Now(),
	}
	if err := b.loadTopics(); err != nil {
		_ = b.Close()
		return nil, err
	}
	if err := b.loadGroups(); err != nil {
		_ = b.Close()
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	b.cancel = cancel
	b.wg.Add(1)
	go b.janitor(ctx)
	if cfg.Fsync == "interval" {
		b.wg.Add(1)
		go b.syncLoop(ctx)
	}
	return b, nil
}

func (b *Broker) loadTopics() error {
	entries, err := os.ReadDir(filepath.Join(b.cfg.DataDir, "topics"))
	if err != nil {
		return err
	}
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		dir := filepath.Join(b.cfg.DataDir, "topics", e.Name())
		if _, err := os.Stat(filepath.Join(dir, "topic.json")); err != nil {
			continue
		}
		t, err := openTopic(b, dir)
		if err != nil {
			return err
		}
		b.topics[t.meta.Name] = t
	}
	// Link dead letter topics, creating them when missing.
	names := make([]string, 0, len(b.topics))
	for name := range b.topics {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		t := b.topics[name]
		if strings.HasSuffix(name, ".dlq") {
			continue
		}
		dlqName := name + ".dlq"
		dlq := b.topics[dlqName]
		if dlq == nil {
			dlq, err = b.createTopic(dlqName, TopicOptions{Partitions: 1, RetentionMs: &t.meta.RetentionMs, RetentionBytes: &t.meta.RetentionBytes, SegmentBytes: &t.meta.SegmentBytes})
			if err != nil {
				return fmt.Errorf("create dead letter topic for %s: %w", name, err)
			}
			b.topics[dlqName] = dlq
		}
		t.dlq = dlq
	}
	return nil
}

func (b *Broker) loadGroups() error {
	root := filepath.Join(b.cfg.DataDir, "groups")
	groups, err := os.ReadDir(root)
	if err != nil {
		return err
	}
	for _, ge := range groups {
		if !ge.IsDir() {
			continue
		}
		topics, err := os.ReadDir(filepath.Join(root, ge.Name()))
		if err != nil {
			continue
		}
		for _, te := range topics {
			if !te.IsDir() {
				continue
			}
			t := b.topics[te.Name()]
			if t == nil {
				continue
			}
			path := offsetStorePath(b.cfg.DataDir, ge.Name(), te.Name())
			if _, err := os.Stat(path); err != nil {
				continue
			}
			g, err := openGroup(b, ge.Name(), t)
			if err != nil {
				return err
			}
			b.groups[groupKey(ge.Name(), te.Name())] = g
		}
	}
	return nil
}

// createTopic must be called with b.mu held.
func (b *Broker) createTopic(name string, opts TopicOptions) (*topic, error) {
	if err := ValidateTopicName(name); err != nil {
		return nil, err
	}
	partitions := opts.Partitions
	if partitions == 0 {
		partitions = b.cfg.DefaultPartitions
	}
	if partitions < 1 || partitions > 1024 {
		return nil, fmt.Errorf("%w: partitions must be between 1 and 1024", ErrInvalid)
	}
	meta := TopicMeta{
		Name:           name,
		Partitions:     partitions,
		RetentionMs:    b.cfg.DefaultRetentionMs,
		RetentionBytes: b.cfg.DefaultRetentionBytes,
		SegmentBytes:   b.cfg.SegmentBytes,
		CreatedAt:      time.Now().UTC(),
	}
	if opts.RetentionMs != nil {
		if *opts.RetentionMs < 0 {
			return nil, fmt.Errorf("%w: retention_ms cannot be negative", ErrInvalid)
		}
		meta.RetentionMs = *opts.RetentionMs
	}
	if opts.RetentionBytes != nil {
		if *opts.RetentionBytes < 0 {
			return nil, fmt.Errorf("%w: retention_bytes cannot be negative", ErrInvalid)
		}
		meta.RetentionBytes = *opts.RetentionBytes
	}
	if opts.SegmentBytes != nil {
		if *opts.SegmentBytes < 1<<20 {
			return nil, fmt.Errorf("%w: segment_bytes must be at least 1 MiB", ErrInvalid)
		}
		meta.SegmentBytes = *opts.SegmentBytes
	}
	if _, err := os.Stat(topicDir(b.cfg.DataDir, name)); err == nil {
		return nil, fmt.Errorf("%w: topic %q", ErrExists, name)
	}
	t, err := newTopic(b, meta)
	if err != nil {
		return nil, err
	}
	// A dead letter topic is created for every normal topic. DLQ topics are
	// terminal and never get one of their own.
	if !strings.HasSuffix(name, ".dlq") {
		dlqName := name + ".dlq"
		dlq, err := b.createTopic(dlqName, TopicOptions{
			Partitions:     1,
			RetentionMs:    &meta.RetentionMs,
			RetentionBytes: &meta.RetentionBytes,
			SegmentBytes:   &meta.SegmentBytes,
		})
		if err != nil {
			_ = t.delete()
			return nil, fmt.Errorf("create dead letter topic: %w", err)
		}
		t.dlq = dlq
	}
	return t, nil
}

// CreateTopic creates a topic and its dead letter topic.
func (b *Broker) CreateTopic(name string, opts TopicOptions) (TopicMeta, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return TopicMeta{}, ErrClosed
	}
	if _, ok := b.topics[name]; ok {
		return TopicMeta{}, fmt.Errorf("%w: topic %q", ErrExists, name)
	}
	t, err := b.createTopic(name, opts)
	if err != nil {
		return TopicMeta{}, err
	}
	b.topics[name] = t
	if t.dlq != nil {
		b.topics[t.dlq.meta.Name] = t.dlq
	}
	return t.meta, nil
}

// DeleteTopic removes a topic, its groups and its dead letter topic.
func (b *Broker) DeleteTopic(name string) error {
	b.mu.Lock()
	t := b.topics[name]
	if t == nil {
		b.mu.Unlock()
		return fmt.Errorf("%w: topic %q", ErrNotFound, name)
	}
	delete(b.topics, name)
	var groups []*consumerGroup
	for key, g := range b.groups {
		if g.topic.meta.Name == name {
			delete(b.groups, key)
			groups = append(groups, g)
		}
	}
	dlq := t.dlq
	if dlq != nil {
		delete(b.topics, dlq.meta.Name)
		for key, g := range b.groups {
			if g.topic.meta.Name == dlq.meta.Name {
				delete(b.groups, key)
				groups = append(groups, g)
			}
		}
	}
	b.mu.Unlock()

	for _, g := range groups {
		_ = g.close()
		_ = os.RemoveAll(filepath.Join(b.cfg.DataDir, "groups", g.name, g.topic.meta.Name))
	}
	if err := t.delete(); err != nil {
		return err
	}
	if dlq != nil {
		_ = dlq.delete()
	}
	b.dedupe.clearTopic(name)
	if dlq != nil {
		b.dedupe.clearTopic(dlq.meta.Name)
	}
	return nil
}

// GetTopic returns a topic snapshot.
func (b *Broker) GetTopic(name string) (TopicStats, error) {
	b.mu.RLock()
	t := b.topics[name]
	if t == nil {
		b.mu.RUnlock()
		return TopicStats{}, fmt.Errorf("%w: topic %q", ErrNotFound, name)
	}
	groupCount := 0
	for _, g := range b.groups {
		if g.topic.meta.Name == name {
			groupCount++
		}
	}
	b.mu.RUnlock()
	return t.stats(groupCount), nil
}

// ListTopics returns snapshots of all topics.
func (b *Broker) ListTopics() []TopicStats {
	b.mu.RLock()
	type item struct {
		t      *topic
		groups int
	}
	items := make([]item, 0, len(b.topics))
	for _, t := range b.topics {
		items = append(items, item{t: t})
	}
	for _, g := range b.groups {
		for i := range items {
			if items[i].t.meta.Name == g.topic.meta.Name {
				items[i].groups++
			}
		}
	}
	b.mu.RUnlock()

	out := make([]TopicStats, 0, len(items))
	for _, it := range items {
		out = append(out, it.t.stats(it.groups))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Meta.Name < out[j].Meta.Name })
	return out
}

// Publish appends messages to a topic, creating it when auto creation is on.
// Messages that carry a msg_id already stored inside the dedupe window are not
// appended again; their original partition and offset are returned with
// Deduped set.
func (b *Broker) Publish(topicName string, msgs []PublishMessage) ([]PublishResult, error) {
	if len(msgs) == 0 {
		return nil, fmt.Errorf("%w: no messages", ErrInvalid)
	}
	if len(msgs) > b.cfg.MaxBatch {
		return nil, fmt.Errorf("%w: batch of %d exceeds max %d", ErrInvalid, len(msgs), b.cfg.MaxBatch)
	}
	if err := ValidateTopicName(topicName); err != nil {
		return nil, err
	}
	for i := range msgs {
		if err := ValidateMsgID(msgs[i].MsgID); err != nil {
			return nil, err
		}
	}
	t, err := b.topicFor(topicName)
	if err != nil {
		return nil, err
	}
	if b.dedupe == nil {
		results, err := t.Publish(msgs)
		if err != nil {
			b.metrics.PublishErrors.Add(1)
			return results, err
		}
		b.notifyGroups(topicName)
		return results, nil
	}

	keyFor := func(id string) string { return topicName + "\x00" + id }
	seen := make(map[string]int, len(msgs))
	keys := make([]string, 0, len(msgs))
	for i, m := range msgs {
		if m.MsgID == "" {
			continue
		}
		if _, ok := seen[m.MsgID]; !ok {
			seen[m.MsgID] = i
			keys = append(keys, keyFor(m.MsgID))
		}
	}
	locks := b.dedupe.lockKeys(keys)
	defer b.dedupe.unlockKeys(locks)

	now := time.Now()
	results := make([]PublishResult, len(msgs))
	duplicateOf := make(map[int]int)
	pending := make([]int, 0, len(msgs))
	pendingIDs := make(map[int]string)
	for i, m := range msgs {
		if m.MsgID == "" {
			pending = append(pending, i)
			continue
		}
		first := seen[m.MsgID]
		if first != i {
			duplicateOf[i] = first
			continue
		}
		if res, ok := b.dedupe.lookup(keyFor(m.MsgID), now); ok {
			res.Deduped = true
			results[i] = res
			continue
		}
		pending = append(pending, i)
		pendingIDs[i] = m.MsgID
	}

	if len(pending) > 0 {
		batch := make([]PublishMessage, len(pending))
		for j, idx := range pending {
			batch[j] = msgs[idx]
		}
		published, err := t.Publish(batch)
		if err != nil {
			b.metrics.PublishErrors.Add(1)
			return results, err
		}
		for j, idx := range pending {
			results[idx] = published[j]
		}
		for i, first := range duplicateOf {
			res := results[first]
			res.Deduped = true
			results[i] = res
		}
		for idx, id := range pendingIDs {
			b.dedupe.store(keyFor(id), results[idx], now)
		}
		b.notifyGroups(topicName)
	} else {
		for i, first := range duplicateOf {
			res := results[first]
			res.Deduped = true
			results[i] = res
		}
	}

	var deduped uint64
	for _, res := range results {
		if res.Deduped {
			deduped++
		}
	}
	if deduped > 0 {
		b.metrics.Deduped.Add(deduped)
	}
	return results, nil
}

func (b *Broker) topicFor(name string) (*topic, error) {
	b.mu.RLock()
	t := b.topics[name]
	b.mu.RUnlock()
	if t != nil {
		return t, nil
	}
	if !b.cfg.AutoCreateTopics {
		return nil, fmt.Errorf("%w: topic %q", ErrNotFound, name)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if t := b.topics[name]; t != nil {
		return t, nil
	}
	if b.closed {
		return nil, ErrClosed
	}
	t, err := b.createTopic(name, TopicOptions{})
	if err != nil {
		return nil, err
	}
	b.topics[name] = t
	if t.dlq != nil {
		b.topics[t.dlq.meta.Name] = t.dlq
	}
	return t, nil
}

// Read returns raw records for the admin console and debugging.
func (b *Broker) Read(topicName string, partition int, offset int64, limit int) ([]logstore.Record, error) {
	b.mu.RLock()
	t := b.topics[topicName]
	b.mu.RUnlock()
	if t == nil {
		return nil, fmt.Errorf("%w: topic %q", ErrNotFound, topicName)
	}
	return t.Read(partition, offset, limit, 4<<20)
}

// UpdateTopicRetention changes retention at runtime.
func (b *Broker) UpdateTopicRetention(name string, ms, bytes *int64) (TopicStats, error) {
	b.mu.RLock()
	t := b.topics[name]
	b.mu.RUnlock()
	if t == nil {
		return TopicStats{}, fmt.Errorf("%w: topic %q", ErrNotFound, name)
	}
	if err := t.UpdateRetention(ms, bytes); err != nil {
		return TopicStats{}, err
	}
	if t.dlq != nil {
		_ = t.dlq.UpdateRetention(ms, bytes)
	}
	return b.GetTopic(name)
}

// PurgeTopic removes all messages but keeps offsets continuous.
func (b *Broker) PurgeTopic(name string) error {
	b.mu.RLock()
	t := b.topics[name]
	b.mu.RUnlock()
	if t == nil {
		return fmt.Errorf("%w: topic %q", ErrNotFound, name)
	}
	b.dedupe.clearTopic(name)
	return t.purge()
}

// Consume delivers messages from a group.
func (b *Broker) Consume(req ConsumeRequest) (ConsumeResult, error) {
	return b.ConsumeContext(context.Background(), req)
}

// ConsumeContext is Consume with cancellation support.
func (b *Broker) ConsumeContext(ctx context.Context, req ConsumeRequest) (ConsumeResult, error) {
	if err := ValidateGroupName(req.Group); err != nil {
		return ConsumeResult{}, err
	}
	if err := ValidateConsumerID(req.Consumer); err != nil {
		return ConsumeResult{}, err
	}
	if req.MaxMessages < 0 || req.MaxMessages > 1000 {
		return ConsumeResult{}, fmt.Errorf("%w: max_messages must be between 0 and 1000", ErrInvalid)
	}
	if req.MaxWait < 0 || req.MaxWait > 30*time.Second {
		return ConsumeResult{}, fmt.Errorf("%w: max_wait must be between 0 and 30s", ErrInvalid)
	}
	t, g, err := b.topicAndGroup(req.Group, req.Topic)
	if err != nil {
		b.metrics.ConsumeErrors.Add(1)
		return ConsumeResult{}, err
	}
	if req.Partition != nil {
		if *req.Partition < 0 || *req.Partition >= len(t.logs) {
			return ConsumeResult{}, fmt.Errorf("%w: partition out of range", ErrInvalid)
		}
	}
	res, err := g.consume(ctx, req)
	if err != nil && !errors.Is(err, context.Canceled) {
		b.metrics.ConsumeErrors.Add(1)
	}
	return res, err
}

func (b *Broker) topicAndGroup(groupName, topicName string) (*topic, *consumerGroup, error) {
	if err := ValidateGroupName(groupName); err != nil {
		return nil, nil, err
	}
	if err := ValidateTopicName(topicName); err != nil {
		return nil, nil, err
	}
	t, err := b.topicFor(topicName)
	if err != nil {
		return nil, nil, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, nil, ErrClosed
	}
	if b.topics[topicName] != t {
		return nil, nil, fmt.Errorf("%w: topic %q", ErrNotFound, topicName)
	}
	key := groupKey(groupName, topicName)
	g := b.groups[key]
	if g == nil {
		g, err = openGroup(b, groupName, t)
		if err != nil {
			return nil, nil, err
		}
		b.groups[key] = g
	}
	return t, g, nil
}

func (b *Broker) group(groupName, topicName string) (*consumerGroup, error) {
	if err := ValidateGroupName(groupName); err != nil {
		return nil, err
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	g := b.groups[groupKey(groupName, topicName)]
	if g == nil {
		return nil, fmt.Errorf("%w: group %q on topic %q", ErrNotFound, groupName, topicName)
	}
	return g, nil
}

// Ack acknowledges offsets for a group partition.
func (b *Broker) Ack(groupName, topicName string, partition int, offsets []int64) (int64, error) {
	g, err := b.group(groupName, topicName)
	if err != nil {
		return 0, err
	}
	return g.Ack(partition, offsets)
}

// Nack rejects offsets for a group partition.
func (b *Broker) Nack(groupName, topicName string, partition int, offsets []int64, requeue bool, delay time.Duration) (int64, error) {
	g, err := b.group(groupName, topicName)
	if err != nil {
		return 0, err
	}
	return g.Nack(partition, offsets, requeue, delay)
}

// Extend renews the visibility timeout of in-flight offsets (in-progress).
func (b *Broker) Extend(groupName, topicName string, partition int, offsets []int64) (int64, error) {
	g, err := b.group(groupName, topicName)
	if err != nil {
		return 0, err
	}
	return g.Extend(partition, offsets)
}

// ResetGroup moves committed offsets. Set exactly one of offset or timestamp;
// timestamp targets the first record at or after that instant.
func (b *Broker) ResetGroup(groupName, topicName string, partition *int, offset string, timestamp *time.Time) error {
	g, err := b.group(groupName, topicName)
	if err != nil {
		return err
	}
	return g.Reset(partition, offset, timestamp)
}

// TouchGroup keeps a consumer member alive without consuming.
func (b *Broker) TouchGroup(groupName, topicName, consumer string) error {
	if err := ValidateConsumerID(consumer); err != nil {
		return err
	}
	g, err := b.group(groupName, topicName)
	if err != nil {
		return err
	}
	g.touch(consumer)
	return nil
}

// DeleteGroup removes a group and its offsets.
func (b *Broker) DeleteGroup(groupName, topicName string) error {
	if err := ValidateGroupName(groupName); err != nil {
		return err
	}
	if err := ValidateTopicName(topicName); err != nil {
		return err
	}
	b.mu.Lock()
	key := groupKey(groupName, topicName)
	g := b.groups[key]
	if g == nil {
		b.mu.Unlock()
		return fmt.Errorf("%w: group %q", ErrNotFound, groupName)
	}
	delete(b.groups, key)
	b.mu.Unlock()

	_ = g.close()
	dir := filepath.Join(b.cfg.DataDir, "groups", groupName, topicName)
	if err := os.RemoveAll(dir); err != nil {
		return err
	}
	_ = os.Remove(filepath.Join(b.cfg.DataDir, "groups", groupName))
	return nil
}

// ListGroups returns every group snapshot, optionally filtered by topic.
func (b *Broker) ListGroups(topicName string) []GroupStats {
	b.mu.RLock()
	groups := make([]*consumerGroup, 0, len(b.groups))
	for _, g := range b.groups {
		if topicName == "" || g.topic.meta.Name == topicName {
			groups = append(groups, g)
		}
	}
	b.mu.RUnlock()
	out := make([]GroupStats, 0, len(groups))
	for _, g := range groups {
		out = append(out, g.Stats())
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Topic == out[j].Topic {
			return out[i].Name < out[j].Name
		}
		return out[i].Topic < out[j].Topic
	})
	return out
}

// GetGroup returns one group snapshot.
func (b *Broker) GetGroup(groupName, topicName string) (GroupStats, error) {
	g, err := b.group(groupName, topicName)
	if err != nil {
		return GroupStats{}, err
	}
	return g.Stats(), nil
}

// Stats is a broker-wide snapshot.
type Stats struct {
	Version       string          `json:"version"`
	UptimeSeconds int64           `json:"uptime_seconds"`
	StartedAt     time.Time       `json:"started_at"`
	Topics        int             `json:"topics"`
	Partitions    int             `json:"partitions"`
	Groups        int             `json:"groups"`
	Messages      int64           `json:"messages"`
	Bytes         int64           `json:"bytes"`
	Metrics       MetricsSnapshot `json:"metrics"`
	DataDir       string          `json:"data_dir"`
}

// Stats returns a broker-wide snapshot.
func (b *Broker) Stats() Stats {
	topics := b.ListTopics()
	groups := b.ListGroups("")
	st := Stats{
		Version:       b.cfg.Version,
		StartedAt:     b.start,
		UptimeSeconds: int64(time.Since(b.start).Seconds()),
		Topics:        len(topics),
		Groups:        len(groups),
		Metrics:       b.metrics.Snapshot(),
		DataDir:       b.cfg.DataDir,
	}
	for _, t := range topics {
		st.Partitions += len(t.Partitions)
		st.Messages += t.Messages
		st.Bytes += t.Bytes
	}
	return st
}

// StorageError returns the first fsync failure that stopped a partition from
// accepting writes, or nil while every partition is writable.
func (b *Broker) StorageError() error {
	b.mu.RLock()
	topics := make([]*topic, 0, len(b.topics))
	for _, t := range b.topics {
		topics = append(topics, t)
	}
	b.mu.RUnlock()
	for _, t := range topics {
		t.mu.RLock()
		for _, l := range t.logs {
			if err := l.Failed(); err != nil {
				t.mu.RUnlock()
				return err
			}
		}
		t.mu.RUnlock()
	}
	return nil
}

// Metrics returns the counter snapshot.
func (b *Broker) Metrics() MetricsSnapshot { return b.metrics.Snapshot() }

func (b *Broker) notifyGroups(topicName string) {
	b.mu.RLock()
	groups := make([]*consumerGroup, 0, len(b.groups))
	for _, g := range b.groups {
		if g.topic.meta.Name == topicName {
			groups = append(groups, g)
		}
	}
	b.mu.RUnlock()
	for _, g := range groups {
		g.notify()
	}
}

func (b *Broker) janitor(ctx context.Context) {
	defer b.wg.Done()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			b.mu.RLock()
			topics := make([]*topic, 0, len(b.topics))
			for _, t := range b.topics {
				topics = append(topics, t)
			}
			groups := make([]*consumerGroup, 0, len(b.groups))
			for _, g := range b.groups {
				groups = append(groups, g)
			}
			b.mu.RUnlock()
			for _, t := range topics {
				t.enforceRetention(now)
			}
			if b.dedupe != nil {
				b.dedupe.prune(now)
			}
			for _, g := range groups {
				if g.expire(now) && g.topic.dlq != nil {
					b.notifyGroups(g.topic.dlq.meta.Name)
				}
			}
		}
	}
}

func (b *Broker) syncLoop(ctx context.Context) {
	defer b.wg.Done()
	ticker := time.NewTicker(b.cfg.SyncInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			b.mu.RLock()
			topics := make([]*topic, 0, len(b.topics))
			for _, t := range b.topics {
				topics = append(topics, t)
			}
			groups := make([]*consumerGroup, 0, len(b.groups))
			for _, g := range b.groups {
				groups = append(groups, g)
			}
			b.mu.RUnlock()
			for _, t := range topics {
				if err := t.sync(); err != nil && t.syncFailureLogged.CompareAndSwap(false, true) {
					b.logger.Error("fsync failed, topic stopped accepting writes", "topic", t.meta.Name, "error", err)
				}
			}
			for _, g := range groups {
				g.syncOffsets()
			}
		}
	}
}

// Close flushes and closes every log and offset store.
func (b *Broker) Close() error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	if b.cancel != nil {
		b.cancel()
	}
	topics := make([]*topic, 0, len(b.topics))
	for _, t := range b.topics {
		topics = append(topics, t)
	}
	groups := make([]*consumerGroup, 0, len(b.groups))
	for _, g := range b.groups {
		groups = append(groups, g)
	}
	b.topics = map[string]*topic{}
	b.groups = map[string]*consumerGroup{}
	b.mu.Unlock()

	b.wg.Wait()
	var first error
	for _, g := range groups {
		if err := g.close(); err != nil && first == nil {
			first = err
		}
	}
	for _, t := range topics {
		if err := t.close(); err != nil && first == nil {
			first = err
		}
	}
	// Released last, after every file is flushed and closed, so a standby
	// waiting on the lock never opens a half-closed log.
	if err := unlockDataDir(b.lock); err != nil && first == nil {
		first = err
	}
	b.lock = nil
	return first
}
