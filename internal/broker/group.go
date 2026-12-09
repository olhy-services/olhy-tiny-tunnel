package broker

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/olhy-services/olhy-tiny-tunnel/internal/logstore"
)

// Message is a delivered record.
type Message struct {
	Topic     string            `json:"topic"`
	Partition int               `json:"partition"`
	Offset    int64             `json:"offset"`
	Timestamp time.Time         `json:"timestamp"`
	MsgID     string            `json:"msg_id,omitempty"`
	Key       []byte            `json:"-"`
	Value     []byte            `json:"-"`
	Headers   []logstore.Header `json:"headers,omitempty"`
	Attempts  int               `json:"attempts"`
}

// ConsumeRequest asks for messages from one consumer group.
type ConsumeRequest struct {
	Topic       string
	Group       string
	Consumer    string
	MaxMessages int
	MaxWait     time.Duration
	Partition   *int
}

// ConsumeResult is returned by Consume. Partitions lists the partitions
// currently assigned to the consumer.
type ConsumeResult struct {
	Messages   []Message
	Partitions []int
	Lag        int64
}

// GroupMember is a live consumer in a group.
type GroupMember struct {
	ID       string    `json:"id"`
	LastSeen time.Time `json:"last_seen"`
}

// PartitionAssignment describes one partition of a group.
type PartitionAssignment struct {
	Partition  int    `json:"partition"`
	Consumer   string `json:"consumer,omitempty"`
	Committed  int64  `json:"committed_offset"`
	Delivered  int64  `json:"delivered_offset"`
	NextOffset int64  `json:"next_offset"`
	Inflight   int    `json:"inflight"`
	Lag        int64  `json:"lag"`
}

// GroupStats is a snapshot of a consumer group.
type GroupStats struct {
	Name         string                `json:"name"`
	Topic        string                `json:"topic"`
	Members      []GroupMember         `json:"members"`
	Partitions   []PartitionAssignment `json:"partitions"`
	TotalLag     int64                 `json:"total_lag"`
	Inflight     int                   `json:"inflight"`
	Redeliveries int                   `json:"pending_redeliveries"`
}

type delivery struct {
	deadline time.Time
	attempts int
	consumer string
}

type redelivery struct {
	offset   int64
	attempts int
	due      time.Time // zero means immediately eligible
}

type groupPartition struct {
	commit     int64
	delivered  int64
	inflight   map[int64]*delivery
	acked      map[int64]struct{}
	redelivery []redelivery
}

type consumerGroup struct {
	b     *Broker
	name  string
	topic *topic
	store *offsetStore

	mu      sync.Mutex
	members map[string]time.Time
	parts   map[int]*groupPartition
	wake    chan struct{}
	cursor  int
	closed  bool
}

func groupKey(group, topic string) string { return group + "\x00" + topic }

func openGroup(b *Broker, name string, t *topic) (*consumerGroup, error) {
	store, err := openOffsetStore(offsetStorePath(b.cfg.DataDir, name, t.meta.Name), b.cfg.Fsync == "always")
	if err != nil {
		return nil, err
	}
	g := &consumerGroup{
		b:       b,
		name:    name,
		topic:   t,
		store:   store,
		members: map[string]time.Time{},
		parts:   map[int]*groupPartition{},
		wake:    make(chan struct{}, 1),
	}
	for p, l := range t.logs {
		commit, ok := store.get(p)
		oldest := l.OldestOffset()
		next := l.NextOffset()
		if !ok {
			commit = oldest
		}
		if commit < oldest {
			commit = oldest
		}
		if commit > next {
			commit = next
		}
		g.parts[p] = &groupPartition{
			commit:    commit,
			delivered: commit,
			inflight:  map[int64]*delivery{},
			acked:     map[int64]struct{}{},
		}
	}
	return g, nil
}

func (g *consumerGroup) notify() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return
	}
	select {
	case g.wake <- struct{}{}:
	default:
	}
}

// nextDue reports (without blocking) when the next queued redelivery becomes
// eligible for this consumer.
func (g *consumerGroup) nextDue(consumer string) time.Time {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return time.Time{}
	}
	return g.nextDueLocked(consumer)
}

func (g *consumerGroup) touch(consumer string) {
	g.mu.Lock()
	g.members[consumer] = time.Now()
	g.mu.Unlock()
}

func (g *consumerGroup) expireMembersLocked(now time.Time) bool {
	changed := false
	for id, seen := range g.members {
		if now.Sub(seen) <= g.b.cfg.SessionTimeout {
			continue
		}
		delete(g.members, id)
		changed = true
		for _, ps := range g.parts {
			for off, d := range ps.inflight {
				if d.consumer != id {
					continue
				}
				delete(ps.inflight, off)
				ps.redelivery = append(ps.redelivery, redelivery{offset: off, attempts: d.attempts})
				g.b.metrics.Redelivered.Add(1)
			}
		}
	}
	return changed
}

func (g *consumerGroup) assignmentLocked(consumer string) []int {
	ids := make([]string, 0, len(g.members))
	for id := range g.members {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	idx := -1
	for i, id := range ids {
		if id == consumer {
			idx = i
			break
		}
	}
	if idx < 0 || len(ids) == 0 {
		return nil
	}
	out := make([]int, 0, len(g.parts))
	for p := range g.parts {
		if p%len(ids) == idx {
			out = append(out, p)
		}
	}
	sort.Ints(out)
	return out
}

func (g *consumerGroup) toDLQLocked(partition int, offset int64, attempts int, reason string) bool {
	dlq := g.topic.dlq
	if dlq == nil {
		g.b.metrics.Dropped.Add(1)
		return true
	}
	recs, err := g.topic.Read(partition, offset, 1, 4<<20)
	if err != nil {
		if !errors.Is(err, logstore.ErrOffsetOutOfRange) {
			g.b.logger.Error("read message for DLQ", "topic", g.topic.meta.Name, "partition", partition, "offset", offset, "error", err)
			return false
		}
		return true // record already expired, nothing to move
	}
	if len(recs) == 0 {
		return true
	}
	rec := recs[0]
	headers := make([]logstore.Header, 0, len(rec.Headers)+6)
	headers = append(headers, rec.Headers...)
	headers = append(headers,
		logstore.Header{Key: "x-original-topic", Value: g.topic.meta.Name},
		logstore.Header{Key: "x-original-partition", Value: strconv.Itoa(partition)},
		logstore.Header{Key: "x-original-offset", Value: strconv.FormatInt(offset, 10)},
		logstore.Header{Key: "x-attempts", Value: strconv.Itoa(attempts)},
		logstore.Header{Key: "x-error", Value: reason},
		logstore.Header{Key: "x-failed-at", Value: time.Now().UTC().Format(time.RFC3339Nano)},
	)
	// The dead letter copy keeps the original id so a consumer can still
	// trace the message by msg_id.
	_, err = dlq.Publish([]PublishMessage{{
		Key:       rec.Key,
		Value:     rec.Value,
		Headers:   headers,
		Timestamp: time.Now().UTC(),
		MsgID:     MsgIDFromHeaders(rec.Headers),
	}})
	if err != nil {
		g.b.logger.Error("publish to dead letter topic", "topic", g.topic.meta.Name, "error", err)
		return false
	}
	g.b.metrics.DLQ.Add(1)
	return true
}

func (g *consumerGroup) advanceLocked(partition int, ps *groupPartition) {
	before := ps.commit
	for {
		if _, ok := ps.acked[ps.commit]; !ok {
			break
		}
		delete(ps.acked, ps.commit)
		ps.commit++
	}
	if ps.commit != before {
		if err := g.store.set(partition, ps.commit); err != nil {
			g.b.logger.Error("persist committed offset", "group", g.name, "topic", g.topic.meta.Name, "partition", partition, "error", err)
		}
	}
}

func (g *consumerGroup) expireDeliveriesLocked(now time.Time) bool {
	dlqTouched := false
	for p, ps := range g.parts {
		for off, d := range ps.inflight {
			if now.Before(d.deadline) {
				continue
			}
			delete(ps.inflight, off)
			attempts := d.attempts + 1
			if attempts >= g.b.cfg.MaxAttempts {
				if g.toDLQLocked(p, off, attempts, "visibility_timeout") {
					ps.acked[off] = struct{}{}
					dlqTouched = true
				} else {
					ps.redelivery = append(ps.redelivery, redelivery{offset: off, attempts: d.attempts})
				}
			} else {
				ps.redelivery = append(ps.redelivery, redelivery{
					offset:   off,
					attempts: attempts,
					due:      d.deadline.Add(g.redeliveryDelay(attempts)),
				})
				g.b.metrics.Redelivered.Add(1)
			}
		}
		g.advanceLocked(p, ps)
	}
	return dlqTouched
}

// redeliveryDelay returns the extra wait added after the visibility deadline
// elapsed, so total time between attempts doubles: visibility, 2x, 4x, capped
// at five minutes. The elapsed visibility window already counts as the first
// interval, which keeps a single failure redelivering immediately.
func (g *consumerGroup) redeliveryDelay(attempts int) time.Duration {
	const cap = 5 * time.Minute
	total := g.b.cfg.VisibilityTimeout
	for i := 1; i < attempts && total < cap; i++ {
		total *= 2
	}
	if total > cap {
		total = cap
	}
	if extra := total - g.b.cfg.VisibilityTimeout; extra > 0 {
		return extra
	}
	return 0
}

func (g *consumerGroup) collect(consumer string, max int) (ConsumeResult, bool, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return ConsumeResult{}, false, ErrClosed
	}
	if max <= 0 {
		max = 1
	}
	now := time.Now()
	g.members[consumer] = now
	g.expireMembersLocked(now)
	dlqTouched := g.expireDeliveriesLocked(now)

	assigned := g.assignmentLocked(consumer)
	result := ConsumeResult{Partitions: assigned}
	if len(assigned) == 0 {
		result.Lag = g.pendingLocked()
		return result, dlqTouched, nil
	}

	// Rotate the starting partition so a busy partition cannot starve others.
	start := 0
	if len(assigned) > 0 {
		start = g.cursor % len(assigned)
	}
	g.cursor++
	ordered := make([]int, 0, len(assigned))
	for i := 0; i < len(assigned); i++ {
		ordered = append(ordered, assigned[(start+i)%len(assigned)])
	}

	limit := g.b.cfg.MaxAckPending
	inFlight := 0
	if limit > 0 {
		inFlight = g.inflightCountLocked(consumer)
	}
	for _, p := range ordered {
		if len(result.Messages) >= max || (limit > 0 && inFlight >= limit) {
			break
		}
		ps := g.parts[p]
		lg := g.topic.logs[p]
		oldest := lg.OldestOffset()
		if ps.delivered < oldest {
			ps.delivered = oldest
		}
		if ps.commit < oldest {
			ps.commit = oldest
		}

		// 1. Redeliveries whose backoff has elapsed.
		for len(result.Messages) < max && (limit == 0 || inFlight < limit) {
			idx := -1
			for i, item := range ps.redelivery {
				if item.due.After(now) {
					continue
				}
				idx = i
				break
			}
			if idx < 0 {
				break
			}
			item := ps.redelivery[idx]
			ps.redelivery = append(ps.redelivery[:idx], ps.redelivery[idx+1:]...)
			if item.offset < ps.commit {
				continue
			}
			recs, err := lg.Read(item.offset, 1, 4<<20)
			if err != nil {
				if errors.Is(err, logstore.ErrOffsetOutOfRange) {
					ps.acked[item.offset] = struct{}{}
					continue
				}
				g.b.logger.Error("read redelivery", "topic", g.topic.meta.Name, "partition", p, "offset", item.offset, "error", err)
				continue
			}
			if len(recs) == 0 {
				continue
			}
			if _, exists := ps.inflight[item.offset]; exists {
				continue
			}
			ps.inflight[item.offset] = &delivery{
				deadline: now.Add(g.b.cfg.VisibilityTimeout),
				attempts: item.attempts,
				consumer: consumer,
			}
			inFlight++
			result.Messages = append(result.Messages, Message{
				Topic:     g.topic.meta.Name,
				Partition: p,
				Offset:    recs[0].Offset,
				Timestamp: recs[0].Timestamp,
				MsgID:     MsgIDFromHeaders(recs[0].Headers),
				Key:       recs[0].Key,
				Value:     recs[0].Value,
				Headers:   recs[0].Headers,
				Attempts:  item.attempts,
			})
			if item.attempts > 0 {
				g.b.metrics.Redelivered.Add(1)
			}
		}

		// 2. New records.
		if len(result.Messages) < max && (limit == 0 || inFlight < limit) {
			recs, err := lg.Read(ps.delivered, max-len(result.Messages), 4<<20)
			if err != nil {
				if !errors.Is(err, logstore.ErrOffsetOutOfRange) {
					g.b.logger.Error("read new records", "topic", g.topic.meta.Name, "partition", p, "error", err)
				}
			}
			for _, rec := range recs {
				if limit > 0 && inFlight >= limit {
					break
				}
				ps.delivered = rec.Offset + 1
				ps.inflight[rec.Offset] = &delivery{
					deadline: now.Add(g.b.cfg.VisibilityTimeout),
					attempts: 0,
					consumer: consumer,
				}
				inFlight++
				result.Messages = append(result.Messages, Message{
					Topic:     g.topic.meta.Name,
					Partition: p,
					Offset:    rec.Offset,
					Timestamp: rec.Timestamp,
					MsgID:     MsgIDFromHeaders(rec.Headers),
					Key:       rec.Key,
					Value:     rec.Value,
					Headers:   rec.Headers,
				})
			}
		}
		g.advanceLocked(p, ps)
	}
	g.b.metrics.Consumed.Add(uint64(len(result.Messages)))
	result.Lag = g.pendingLocked()
	return result, dlqTouched, nil
}

func (g *consumerGroup) lagLocked() int64 {
	var lag int64
	for p, ps := range g.parts {
		next := int64(0)
		if p < len(g.topic.logs) {
			next = g.topic.logs[p].NextOffset()
		}
		if next > ps.commit {
			lag += next - ps.commit
		}
	}
	return lag
}

// inflightCountLocked counts messages handed to one consumer that were not
// acknowledged yet. It feeds the optional MaxAckPending limit.
func (g *consumerGroup) inflightCountLocked(consumer string) int {
	var total int
	for _, ps := range g.parts {
		for _, d := range ps.inflight {
			if d.consumer == consumer {
				total++
			}
		}
	}
	return total
}

// nextDueLocked returns the earliest time a queued redelivery becomes eligible
// for this consumer. A zero time means there is nothing scheduled: either there
// is no backlog or the MaxAckPending limit is blocking progress until an ack.
func (g *consumerGroup) nextDueLocked(consumer string) time.Time {
	if g.b.cfg.MaxAckPending > 0 && g.inflightCountLocked(consumer) >= g.b.cfg.MaxAckPending {
		return time.Time{}
	}
	var next time.Time
	for _, p := range g.assignmentLocked(consumer) {
		ps := g.parts[p]
		for _, item := range ps.redelivery {
			if item.offset < ps.commit {
				continue
			}
			if next.IsZero() || item.due.Before(next) {
				next = item.due
			}
		}
	}
	return next
}

// pendingLocked counts messages not yet handed to a consumer, so a consume
// response can answer "is there more waiting?". lagLocked answers the different
// question "how far behind the group is", and includes in-flight deliveries.
func (g *consumerGroup) pendingLocked() int64 {
	var pending int64
	for p, ps := range g.parts {
		next := int64(0)
		if p < len(g.topic.logs) {
			next = g.topic.logs[p].NextOffset()
		}
		if next > ps.delivered {
			pending += next - ps.delivered
		}
	}
	return pending
}

// Consume delivers messages with long polling. It returns early when ctx is
// cancelled, which releases the connection when a client disconnects.
func (g *consumerGroup) consume(ctx context.Context, req ConsumeRequest) (ConsumeResult, error) {
	deadline := time.Now().Add(req.MaxWait)
	for {
		if err := ctx.Err(); err != nil {
			return ConsumeResult{}, err
		}
		res, dlqTouched, err := g.collect(req.Consumer, req.MaxMessages)
		if dlqTouched && g.topic.dlq != nil {
			g.b.notifyGroups(g.topic.dlq.meta.Name)
		}
		if err != nil {
			return ConsumeResult{}, err
		}
		if len(res.Messages) > 0 || !time.Now().Before(deadline) {
			return res, nil
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return res, nil
		}
		wait := remaining
		if due := g.nextDue(req.Consumer); !due.IsZero() {
			if d := time.Until(due); d > 0 && d < wait {
				wait = d
			}
		}
		timer := time.NewTimer(wait)
		select {
		case <-g.wake:
			timer.Stop()
		case <-timer.C:
			// Either the long poll expired or a backoff just elapsed; the loop
			// decides which by re-collecting.
		case <-ctx.Done():
			timer.Stop()
			return res, nil
		}
	}
}

// Ack marks messages as processed. Committed offsets only advance over a
// contiguous prefix, so out-of-order acknowledgements are safe.
func (g *consumerGroup) Ack(partition int, offsets []int64) (int64, error) {
	g.mu.Lock()
	defer func() {
		g.mu.Unlock()
		// An ack frees MaxAckPending capacity and may unblock a waiting poll.
		g.notify()
	}()
	if g.closed {
		return 0, ErrClosed
	}
	ps, ok := g.parts[partition]
	if !ok {
		return 0, fmt.Errorf("%w: partition %d out of range", ErrInvalid, partition)
	}
	var acked uint64
	for _, off := range offsets {
		if off < ps.commit {
			continue
		}
		if off >= ps.delivered {
			return ps.commit, fmt.Errorf("%w: offset %d was not delivered", ErrInvalid, off)
		}
		if _, inflight := ps.inflight[off]; inflight {
			delete(ps.inflight, off)
			ps.acked[off] = struct{}{}
			acked++
			continue
		}
		if _, already := ps.acked[off]; already {
			continue
		}
		return ps.commit, fmt.Errorf("%w: offset %d is not in flight", ErrInvalid, off)
	}
	g.advanceLocked(partition, ps)
	if acked > 0 {
		g.b.metrics.Acked.Add(acked)
	}
	return ps.commit, nil
}

// Extend resets the visibility deadline of in-flight offsets, the equivalent of
// NATS' in-progress acknowledgement. A worker processing a slow message calls it
// before the visibility timeout expires so the message is not redelivered while
// it is still being handled. It does not change the committed offset.
func (g *consumerGroup) Extend(partition int, offsets []int64) (int64, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return 0, ErrClosed
	}
	ps, ok := g.parts[partition]
	if !ok {
		return 0, fmt.Errorf("%w: partition %d out of range", ErrInvalid, partition)
	}
	deadline := time.Now().Add(g.b.cfg.VisibilityTimeout)
	for _, off := range offsets {
		d, inflight := ps.inflight[off]
		if !inflight {
			if off < ps.commit {
				continue
			}
			return ps.commit, fmt.Errorf("%w: offset %d is not in flight", ErrInvalid, off)
		}
		d.deadline = deadline
	}
	return ps.commit, nil
}

// Nack releases messages. When requeue is false, or the retry budget is
// exhausted, messages move to the dead letter topic. delay postpones the
// redelivery; zero means immediately eligible.
func (g *consumerGroup) Nack(partition int, offsets []int64, requeue bool, delay time.Duration) (int64, error) {
	g.mu.Lock()
	defer func() {
		g.mu.Unlock()
		g.notify()
	}()
	if g.closed {
		return 0, ErrClosed
	}
	ps, ok := g.parts[partition]
	if !ok {
		return 0, fmt.Errorf("%w: partition %d out of range", ErrInvalid, partition)
	}
	for _, off := range offsets {
		d, inflight := ps.inflight[off]
		if !inflight {
			if off < ps.commit {
				continue
			}
			return ps.commit, fmt.Errorf("%w: offset %d is not in flight", ErrInvalid, off)
		}
		delete(ps.inflight, off)
		attempts := d.attempts + 1
		if requeue && attempts < g.b.cfg.MaxAttempts {
			item := redelivery{offset: off, attempts: attempts}
			if delay > 0 {
				item.due = time.Now().Add(delay)
			}
			ps.redelivery = append(ps.redelivery, item)
			g.b.metrics.Redelivered.Add(1)
			continue
		}
		reason := "nack"
		if requeue {
			reason = "max_attempts"
		}
		if g.toDLQLocked(partition, off, attempts, reason) {
			ps.acked[off] = struct{}{}
		} else {
			ps.redelivery = append(ps.redelivery, redelivery{offset: off, attempts: d.attempts})
		}
	}
	g.advanceLocked(partition, ps)
	return ps.commit, nil
}

// Reset moves the committed offset of one or all partitions. When timestamp is
// set, the target is the first record at or after it and offset is ignored.
// Otherwise offset accepts "earliest", "latest" or a numeric offset.
func (g *consumerGroup) Reset(partition *int, offset string, timestamp *time.Time) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return ErrClosed
	}
	if timestamp == nil && offset == "" {
		return fmt.Errorf("%w: offset or timestamp is required", ErrInvalid)
	}
	if timestamp != nil && offset != "" {
		return fmt.Errorf("%w: use offset or timestamp, not both", ErrInvalid)
	}
	targets := make([]int, 0, 1)
	if partition != nil {
		if _, ok := g.parts[*partition]; !ok {
			return fmt.Errorf("%w: partition %d out of range", ErrInvalid, *partition)
		}
		targets = append(targets, *partition)
	} else {
		for p := range g.parts {
			targets = append(targets, p)
		}
	}
	for _, p := range targets {
		lg := g.topic.logs[p]
		var value int64
		if timestamp != nil {
			v, err := lg.OffsetForTimestamp(*timestamp)
			if err != nil {
				return err
			}
			value = v
		} else {
			switch offset {
			case "earliest":
				value = lg.OldestOffset()
			case "latest":
				value = lg.NextOffset()
			default:
				v, err := strconv.ParseInt(offset, 10, 64)
				if err != nil {
					return fmt.Errorf("%w: offset must be earliest, latest or a number", ErrInvalid)
				}
				value = v
			}
			if value < lg.OldestOffset() || value > lg.NextOffset() {
				return fmt.Errorf("%w: offset %d out of range [%d, %d]", ErrInvalid, value, lg.OldestOffset(), lg.NextOffset())
			}
		}
		ps := g.parts[p]
		ps.commit = value
		ps.delivered = value
		ps.inflight = map[int64]*delivery{}
		ps.acked = map[int64]struct{}{}
		ps.redelivery = nil
		if err := g.store.setForce(p, value); err != nil {
			return err
		}
	}
	return nil
}

// Stats returns a snapshot used by the admin console.
func (g *consumerGroup) Stats() GroupStats {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := time.Now()
	g.expireMembersLocked(now)
	members := make([]GroupMember, 0, len(g.members))
	for id, seen := range g.members {
		members = append(members, GroupMember{ID: id, LastSeen: seen})
	}
	sort.Slice(members, func(i, j int) bool { return members[i].ID < members[j].ID })

	assign := map[int]string{}
	ids := make([]string, 0, len(g.members))
	for id := range g.members {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		for _, p := range g.assignmentLocked(id) {
			assign[p] = id
		}
	}

	out := GroupStats{Name: g.name, Topic: g.topic.meta.Name, Members: members}
	partitions := make([]int, 0, len(g.parts))
	for p := range g.parts {
		partitions = append(partitions, p)
	}
	sort.Ints(partitions)
	for _, p := range partitions {
		ps := g.parts[p]
		next := g.topic.logs[p].NextOffset()
		lag := int64(0)
		if next > ps.commit {
			lag = next - ps.commit
		}
		out.Partitions = append(out.Partitions, PartitionAssignment{
			Partition:  p,
			Consumer:   assign[p],
			Committed:  ps.commit,
			Delivered:  ps.delivered,
			NextOffset: next,
			Inflight:   len(ps.inflight),
			Lag:        lag,
		})
		out.TotalLag += lag
		out.Inflight += len(ps.inflight)
		out.Redeliveries += len(ps.redelivery)
	}
	return out
}

func (g *consumerGroup) close() error {
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return nil
	}
	g.closed = true
	close(g.wake)
	store := g.store
	g.mu.Unlock()
	return store.close()
}

// expire runs retention-expired deliveries and dead consumer cleanup.
func (g *consumerGroup) expire(now time.Time) bool {
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return false
	}
	g.expireMembersLocked(now)
	dlqTouched := g.expireDeliveriesLocked(now)
	g.mu.Unlock()
	return dlqTouched
}

func (g *consumerGroup) syncOffsets() {
	_ = g.store.sync()
}
