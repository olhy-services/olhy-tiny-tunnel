package broker

import (
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/olhy-services/olhy-tiny-tunnel/internal/config"
	"github.com/olhy-services/olhy-tiny-tunnel/internal/logstore"
)

func testConfig(t *testing.T) config.Config {
	t.Helper()
	cfg := config.Default()
	cfg.DataDir = t.TempDir()
	cfg.DefaultPartitions = 1
	cfg.DefaultRetentionMs = 0
	cfg.DefaultRetentionBytes = 0
	cfg.SegmentBytes = 4 << 20
	cfg.MaxMessageBytes = 1 << 20
	cfg.MaxBodyBytes = 4 << 20
	cfg.MaxBatch = 100
	cfg.Fsync = "never"
	cfg.AutoCreateTopics = false
	cfg.VisibilityTimeout = 50 * time.Millisecond
	cfg.MaxAttempts = 3
	cfg.SessionTimeout = 2 * time.Second
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	return cfg
}

func newTestBroker(t *testing.T, cfg config.Config) *Broker {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	b, err := New(cfg, logger)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	return b
}

func intPtr(v int) *int { return &v }

func TestPublishConsumeAck(t *testing.T) {
	cfg := testConfig(t)
	b := newTestBroker(t, cfg)
	if _, err := b.CreateTopic("orders", TopicOptions{Partitions: 1}); err != nil {
		t.Fatal(err)
	}
	res, err := b.Publish("orders", []PublishMessage{
		{Value: []byte("one")},
		{Value: []byte("two"), Headers: []logstore.Header{{Key: "k", Value: "v"}}},
		{Value: []byte("three")},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(res) != 3 || res[2].Offset != 2 {
		t.Fatalf("unexpected publish result: %+v", res)
	}

	out, err := b.Consume(ConsumeRequest{Topic: "orders", Group: "g1", Consumer: "c1", MaxMessages: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(out.Messages) != 3 {
		t.Fatalf("want 3 messages, got %d", len(out.Messages))
	}
	if string(out.Messages[0].Value) != "one" || out.Messages[0].Attempts != 0 {
		t.Fatalf("first message: %+v", out.Messages[0])
	}
	if len(out.Messages[1].Headers) != 1 || out.Messages[1].Headers[0].Key != "k" {
		t.Fatalf("headers: %+v", out.Messages[1].Headers)
	}

	commit, err := b.Ack("g1", "orders", 0, []int64{0, 2, 1})
	if err != nil {
		t.Fatal(err)
	}
	if commit != 3 {
		t.Fatalf("committed = %d", commit)
	}
	gs, err := b.GetGroup("g1", "orders")
	if err != nil {
		t.Fatal(err)
	}
	if gs.TotalLag != 0 || gs.Inflight != 0 {
		t.Fatalf("group stats: %+v", gs)
	}

	empty, err := b.Consume(ConsumeRequest{Topic: "orders", Group: "g1", Consumer: "c1", MaxMessages: 10})
	if err != nil || len(empty.Messages) != 0 {
		t.Fatalf("expected empty consume: %+v %v", empty, err)
	}

	if _, err := b.Publish("orders", []PublishMessage{{Value: []byte("four")}}); err != nil {
		t.Fatal(err)
	}
	next, err := b.Consume(ConsumeRequest{Topic: "orders", Group: "g1", Consumer: "c1", MaxMessages: 10})
	if err != nil || len(next.Messages) != 1 || next.Messages[0].Offset != 3 {
		t.Fatalf("next consume: %+v %v", next, err)
	}
}

func TestRedeliveryAndDLQ(t *testing.T) {
	cfg := testConfig(t)
	cfg.MaxAttempts = 2
	cfg.VisibilityTimeout = 30 * time.Millisecond
	b := newTestBroker(t, cfg)
	if _, err := b.CreateTopic("jobs", TopicOptions{Partitions: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Publish("jobs", []PublishMessage{{Key: []byte("k"), Value: []byte("payload")}}); err != nil {
		t.Fatal(err)
	}

	first, err := b.Consume(ConsumeRequest{Topic: "jobs", Group: "workers", Consumer: "w1", MaxMessages: 1})
	if err != nil || len(first.Messages) != 1 {
		t.Fatalf("first consume: %+v %v", first, err)
	}
	time.Sleep(45 * time.Millisecond)
	second, err := b.Consume(ConsumeRequest{Topic: "jobs", Group: "workers", Consumer: "w1", MaxMessages: 1})
	if err != nil || len(second.Messages) != 1 {
		t.Fatalf("second consume: %+v %v", second, err)
	}
	if second.Messages[0].Attempts != 1 {
		t.Fatalf("attempts = %d", second.Messages[0].Attempts)
	}

	time.Sleep(45 * time.Millisecond)
	// Third consume expires the second delivery, which exceeds max attempts and
	// moves the message to the dead letter topic.
	third, err := b.Consume(ConsumeRequest{Topic: "jobs", Group: "workers", Consumer: "w1", MaxMessages: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(third.Messages) != 0 {
		t.Fatalf("expected no messages, got %+v", third.Messages)
	}
	dlq, err := b.Read("jobs.dlq", 0, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(dlq) != 1 {
		t.Fatalf("dlq messages = %d", len(dlq))
	}
	if string(dlq[0].Value) != "payload" {
		t.Fatalf("dlq value = %q", dlq[0].Value)
	}
	found := false
	for _, h := range dlq[0].Headers {
		if h.Key == "x-original-topic" && h.Value == "jobs" {
			found = true
		}
	}
	if !found {
		t.Fatalf("missing original topic header: %+v", dlq[0].Headers)
	}
}

func TestGroupOffsetsPersist(t *testing.T) {
	cfg := testConfig(t)
	dir := t.TempDir()
	cfg.DataDir = dir
	b := newTestBroker(t, cfg)
	if _, err := b.CreateTopic("events", TopicOptions{Partitions: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Publish("events", []PublishMessage{{Value: []byte("a")}, {Value: []byte("b")}}); err != nil {
		t.Fatal(err)
	}
	out, err := b.Consume(ConsumeRequest{Topic: "events", Group: "g", Consumer: "c", MaxMessages: 2})
	if err != nil || len(out.Messages) != 2 {
		t.Fatalf("consume: %+v %v", out, err)
	}
	if _, err := b.Ack("g", "events", 0, []int64{0, 1}); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}

	b2 := newTestBroker(t, cfg)
	defer b2.Close()
	again, err := b2.Consume(ConsumeRequest{Topic: "events", Group: "g", Consumer: "c", MaxMessages: 10})
	if err != nil || len(again.Messages) != 0 {
		t.Fatalf("expected committed offsets to survive restart: %+v %v", again, err)
	}
	if _, err := b2.Publish("events", []PublishMessage{{Value: []byte("c")}}); err != nil {
		t.Fatal(err)
	}
	next, err := b2.Consume(ConsumeRequest{Topic: "events", Group: "g", Consumer: "c", MaxMessages: 10})
	if err != nil || len(next.Messages) != 1 || next.Messages[0].Offset != 2 {
		t.Fatalf("next after restart: %+v %v", next, err)
	}
}

func TestPartitionAssignment(t *testing.T) {
	cfg := testConfig(t)
	b := newTestBroker(t, cfg)
	if _, err := b.CreateTopic("wide", TopicOptions{Partitions: 4}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Consume(ConsumeRequest{Topic: "wide", Group: "g", Consumer: "a", MaxMessages: 1}); err != nil {
		t.Fatal(err)
	}
	out2, err := b.Consume(ConsumeRequest{Topic: "wide", Group: "g", Consumer: "b", MaxMessages: 1})
	if err != nil {
		t.Fatal(err)
	}
	out1, err := b.Consume(ConsumeRequest{Topic: "wide", Group: "g", Consumer: "a", MaxMessages: 1})
	if err != nil {
		t.Fatal(err)
	}
	seen := map[int]bool{}
	for _, p := range append(out1.Partitions, out2.Partitions...) {
		if seen[p] {
			t.Fatalf("partition %d assigned twice", p)
		}
		seen[p] = true
	}
	if len(seen) != 4 {
		t.Fatalf("assignments: %v %v", out1.Partitions, out2.Partitions)
	}
}

func TestNackRequeue(t *testing.T) {
	cfg := testConfig(t)
	b := newTestBroker(t, cfg)
	if _, err := b.CreateTopic("nack", TopicOptions{Partitions: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Publish("nack", []PublishMessage{{Value: []byte("x")}}); err != nil {
		t.Fatal(err)
	}
	out, _ := b.Consume(ConsumeRequest{Topic: "nack", Group: "g", Consumer: "c", MaxMessages: 1})
	if len(out.Messages) != 1 {
		t.Fatalf("consume: %+v", out)
	}
	if _, err := b.Nack("g", "nack", 0, []int64{0}, true, 0); err != nil {
		t.Fatal(err)
	}
	again, err := b.Consume(ConsumeRequest{Topic: "nack", Group: "g", Consumer: "c", MaxMessages: 1})
	if err != nil || len(again.Messages) != 1 || again.Messages[0].Attempts != 1 {
		t.Fatalf("requeue: %+v %v", again, err)
	}
}

func TestNackWithDelay(t *testing.T) {
	cfg := testConfig(t)
	b := newTestBroker(t, cfg)
	if _, err := b.CreateTopic("delayed", TopicOptions{Partitions: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Publish("delayed", []PublishMessage{{Value: []byte("x")}}); err != nil {
		t.Fatal(err)
	}
	out, _ := b.Consume(ConsumeRequest{Topic: "delayed", Group: "g", Consumer: "c", MaxMessages: 1})
	if len(out.Messages) != 1 {
		t.Fatalf("consume: %+v", out)
	}
	if _, err := b.Nack("g", "delayed", 0, []int64{0}, true, 100*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	early, _ := b.Consume(ConsumeRequest{Topic: "delayed", Group: "g", Consumer: "c", MaxMessages: 1})
	if len(early.Messages) != 0 {
		t.Fatalf("delayed nack delivered early: %+v", early)
	}
	time.Sleep(150 * time.Millisecond)
	later, err := b.Consume(ConsumeRequest{Topic: "delayed", Group: "g", Consumer: "c", MaxMessages: 1})
	if err != nil || len(later.Messages) != 1 || later.Messages[0].Attempts != 1 {
		t.Fatalf("delayed nack not delivered: %+v %v", later, err)
	}
}

func TestExtendKeepsMessageInflight(t *testing.T) {
	cfg := testConfig(t)
	cfg.VisibilityTimeout = 100 * time.Millisecond
	b := newTestBroker(t, cfg)
	if _, err := b.CreateTopic("slow", TopicOptions{Partitions: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Publish("slow", []PublishMessage{{Value: []byte("x")}}); err != nil {
		t.Fatal(err)
	}
	out, _ := b.Consume(ConsumeRequest{Topic: "slow", Group: "g", Consumer: "c", MaxMessages: 1})
	if len(out.Messages) != 1 {
		t.Fatalf("consume: %+v", out)
	}
	time.Sleep(70 * time.Millisecond)
	if _, err := b.Extend("g", "slow", 0, []int64{0}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(60 * time.Millisecond) // past the original deadline, inside the extension
	if early, _ := b.Consume(ConsumeRequest{Topic: "slow", Group: "g", Consumer: "c", MaxMessages: 1}); len(early.Messages) != 0 {
		t.Fatalf("extended message delivered early: %+v", early)
	}
	time.Sleep(120 * time.Millisecond)
	later, err := b.Consume(ConsumeRequest{Topic: "slow", Group: "g", Consumer: "c", MaxMessages: 1})
	if err != nil || len(later.Messages) != 1 || later.Messages[0].Attempts != 1 {
		t.Fatalf("extended message not redelivered: %+v %v", later, err)
	}
}

func TestMaxAckPending(t *testing.T) {
	cfg := testConfig(t)
	cfg.MaxAckPending = 2
	b := newTestBroker(t, cfg)
	if _, err := b.CreateTopic("limited", TopicOptions{Partitions: 1}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		if _, err := b.Publish("limited", []PublishMessage{{Value: []byte("x")}}); err != nil {
			t.Fatal(err)
		}
	}
	first, _ := b.Consume(ConsumeRequest{Topic: "limited", Group: "g", Consumer: "c", MaxMessages: 10})
	if len(first.Messages) != 2 {
		t.Fatalf("first batch = %d, want 2", len(first.Messages))
	}
	blocked, _ := b.Consume(ConsumeRequest{Topic: "limited", Group: "g", Consumer: "c", MaxMessages: 10})
	if len(blocked.Messages) != 0 {
		t.Fatalf("limit ignored, got %d messages", len(blocked.Messages))
	}
	if _, err := b.Ack("g", "limited", 0, []int64{0, 1}); err != nil {
		t.Fatal(err)
	}
	next, _ := b.Consume(ConsumeRequest{Topic: "limited", Group: "g", Consumer: "c", MaxMessages: 10})
	if len(next.Messages) != 2 || next.Messages[0].Offset != 2 || next.Messages[1].Offset != 3 {
		t.Fatalf("after ack: %+v", next)
	}
}

func TestRedeliveryDelayGrows(t *testing.T) {
	cfg := testConfig(t)
	cfg.VisibilityTimeout = 10 * time.Millisecond
	b := newTestBroker(t, cfg)
	g := &consumerGroup{b: b}
	cases := []struct {
		attempts int
		want     time.Duration
	}{
		{1, 0},
		{2, 10 * time.Millisecond},
		{3, 30 * time.Millisecond},
	}
	for _, c := range cases {
		if got := g.redeliveryDelay(c.attempts); got != c.want {
			t.Fatalf("attempts %d: got %v want %v", c.attempts, got, c.want)
		}
	}
	if got := g.redeliveryDelay(30); got >= 5*time.Minute {
		t.Fatalf("backoff was not capped: %v", got)
	}
}

func TestAutoCreateAndValidation(t *testing.T) {
	cfg := testConfig(t)
	cfg.AutoCreateTopics = true
	b := newTestBroker(t, cfg)
	if _, err := b.Publish("auto.topic", []PublishMessage{{Value: []byte("x")}}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.GetTopic("auto.topic"); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Publish("../escape", []PublishMessage{{Value: []byte("x")}}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected invalid name error, got %v", err)
	}
	if _, err := b.CreateTopic("auto.topic", TopicOptions{}); !errors.Is(err, ErrExists) {
		t.Fatalf("expected exists error, got %v", err)
	}
}

func TestPurgeAndRetentionUpdate(t *testing.T) {
	cfg := testConfig(t)
	b := newTestBroker(t, cfg)
	if _, err := b.CreateTopic("p", TopicOptions{Partitions: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Publish("p", []PublishMessage{{Value: []byte("a")}, {Value: []byte("b")}}); err != nil {
		t.Fatal(err)
	}
	if err := b.PurgeTopic("p"); err != nil {
		t.Fatal(err)
	}
	st, err := b.GetTopic("p")
	if err != nil {
		t.Fatal(err)
	}
	if st.Messages != 0 || st.Partitions[0].NextOffset != 2 {
		t.Fatalf("after purge: %+v", st)
	}
	ms := int64(1000)
	if _, err := b.UpdateTopicRetention("p", &ms, nil); err != nil {
		t.Fatal(err)
	}
	st, _ = b.GetTopic("p")
	if st.Meta.RetentionMs != 1000 {
		t.Fatalf("retention: %d", st.Meta.RetentionMs)
	}
}

func TestDataDirLayout(t *testing.T) {
	cfg := testConfig(t)
	b := newTestBroker(t, cfg)
	if _, err := b.CreateTopic("layout", TopicOptions{Partitions: 2}); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{"0", "1"} {
		if _, err := os.Stat(filepath.Join(cfg.DataDir, "topics", "layout", "partitions", p)); err != nil {
			t.Fatalf("missing partition %s: %v", p, err)
		}
	}
	if _, err := os.Stat(filepath.Join(cfg.DataDir, "topics", "layout", "topic.json")); err != nil {
		t.Fatal(err)
	}
}

func TestDedupeMsgID(t *testing.T) {
	cfg := testConfig(t)
	cfg.DedupeWindow = time.Minute
	cfg.AutoCreateTopics = true
	b := newTestBroker(t, cfg)

	first, err := b.Publish("orders", []PublishMessage{{Value: []byte("one"), MsgID: "order-1"}})
	if err != nil {
		t.Fatal(err)
	}
	if first[0].Deduped || first[0].Offset != 0 {
		t.Fatalf("first publish: %+v", first[0])
	}
	second, err := b.Publish("orders", []PublishMessage{{Value: []byte("one"), MsgID: "order-1"}})
	if err != nil {
		t.Fatal(err)
	}
	if !second[0].Deduped || second[0].Offset != first[0].Offset {
		t.Fatalf("duplicate publish: %+v", second[0])
	}
	if got := b.Metrics().Deduped; got != 1 {
		t.Fatalf("deduped metric = %d", got)
	}

	// The id is scoped per topic: the same id on another topic is new.
	other, err := b.Publish("invoices", []PublishMessage{{Value: []byte("one"), MsgID: "order-1"}})
	if err != nil {
		t.Fatal(err)
	}
	if other[0].Deduped {
		t.Fatalf("msg_id leaked across topics: %+v", other[0])
	}

	// A duplicate inside one batch stores nothing new.
	batch, err := b.Publish("orders", []PublishMessage{
		{Value: []byte("two"), MsgID: "order-2"},
		{Value: []byte("two"), MsgID: "order-2"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if batch[0].Deduped || !batch[1].Deduped || batch[0].Offset != batch[1].Offset {
		t.Fatalf("batch duplicate: %+v", batch)
	}

	st, err := b.GetTopic("orders")
	if err != nil {
		t.Fatal(err)
	}
	if st.Messages != 2 {
		t.Fatalf("stored messages = %d, want 2", st.Messages)
	}

	out, err := b.Consume(ConsumeRequest{Topic: "orders", Group: "g", Consumer: "c", MaxMessages: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(out.Messages) != 2 || out.Messages[0].MsgID != "order-1" {
		t.Fatalf("consumed: %+v", out.Messages)
	}
	var headers int
	for _, h := range out.Messages[0].Headers {
		if h.Key == MsgIDHeader {
			headers++
			if h.Value != "order-1" {
				t.Fatalf("header value = %q", h.Value)
			}
		}
	}
	if headers != 1 {
		t.Fatalf("msg id header count = %d", headers)
	}

	if _, err := b.Publish("orders", []PublishMessage{{Value: []byte("x"), MsgID: "bad\nid"}}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected invalid msg id, got %v", err)
	}
	long := make([]byte, MaxMsgIDBytes+1)
	for i := range long {
		long[i] = 'a'
	}
	if _, err := b.Publish("orders", []PublishMessage{{Value: []byte("x"), MsgID: string(long)}}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected long msg id error, got %v", err)
	}
}

func TestDedupeDisabled(t *testing.T) {
	cfg := testConfig(t)
	cfg.DedupeWindow = 0
	cfg.AutoCreateTopics = true
	b := newTestBroker(t, cfg)
	for i := 0; i < 2; i++ {
		res, err := b.Publish("orders", []PublishMessage{{Value: []byte("x"), MsgID: "same"}})
		if err != nil {
			t.Fatal(err)
		}
		if res[0].Deduped {
			t.Fatalf("dedupe should be off: %+v", res[0])
		}
	}
}

func TestResetGroupByTimestamp(t *testing.T) {
	cfg := testConfig(t)
	cfg.AutoCreateTopics = true
	b := newTestBroker(t, cfg)

	base := time.Now().UTC().Truncate(time.Millisecond)
	msgs := make([]PublishMessage, 3)
	for i := range msgs {
		msgs[i] = PublishMessage{
			Value:     []byte("v"),
			Timestamp: base.Add(time.Duration(i) * time.Second),
		}
	}
	if _, err := b.Publish("events", msgs); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Consume(ConsumeRequest{Topic: "events", Group: "g", Consumer: "c", MaxMessages: 10}); err != nil {
		t.Fatal(err)
	}

	at := base.Add(1500 * time.Millisecond)
	if err := b.ResetGroup("g", "events", nil, "", &at); err != nil {
		t.Fatal(err)
	}
	st, err := b.GetGroup("g", "events")
	if err != nil {
		t.Fatal(err)
	}
	if st.Partitions[0].Committed != 2 {
		t.Fatalf("committed = %d, want 2", st.Partitions[0].Committed)
	}

	// A time after every record lands on the next offset.
	after := base.Add(time.Hour)
	if err := b.ResetGroup("g", "events", nil, "", &after); err != nil {
		t.Fatal(err)
	}
	st, _ = b.GetGroup("g", "events")
	if st.Partitions[0].Committed != 3 {
		t.Fatalf("committed = %d, want 3", st.Partitions[0].Committed)
	}

	if err := b.ResetGroup("g", "events", nil, "earliest", &after); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected both-targets error, got %v", err)
	}
}

func TestDedupeConcurrentPublishersStoreOnce(t *testing.T) {
	cfg := testConfig(t)
	cfg.DedupeWindow = time.Minute
	cfg.AutoCreateTopics = true
	b := newTestBroker(t, cfg)

	const publishers = 24
	var wg sync.WaitGroup
	errs := make(chan error, publishers)
	deduped := make(chan bool, publishers)
	for i := 0; i < publishers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := b.Publish("orders", []PublishMessage{{Value: []byte("once"), MsgID: "same-id"}})
			if err != nil {
				errs <- err
				return
			}
			deduped <- res[0].Deduped
		}()
	}
	wg.Wait()
	close(errs)
	close(deduped)
	for err := range errs {
		t.Fatalf("publish: %v", err)
	}
	stored, duplicates := 0, 0
	for wasDeduped := range deduped {
		if wasDeduped {
			duplicates++
		} else {
			stored++
		}
	}
	if stored != 1 || duplicates != publishers-1 {
		t.Fatalf("stored=%d duplicates=%d, want 1 and %d", stored, duplicates, publishers-1)
	}
	st, err := b.GetTopic("orders")
	if err != nil {
		t.Fatal(err)
	}
	if st.Messages != 1 {
		t.Fatalf("stored messages = %d, want 1", st.Messages)
	}
}

func TestDedupeWindowExpires(t *testing.T) {
	cfg := testConfig(t)
	cfg.DedupeWindow = 30 * time.Millisecond
	cfg.AutoCreateTopics = true
	b := newTestBroker(t, cfg)

	if _, err := b.Publish("orders", []PublishMessage{{Value: []byte("a"), MsgID: "id"}}); err != nil {
		t.Fatal(err)
	}
	if b.dedupe.size() != 1 {
		t.Fatalf("dedupe entries = %d, want 1", b.dedupe.size())
	}
	b.dedupe.prune(time.Now().Add(10 * time.Millisecond))
	if b.dedupe.size() != 1 {
		t.Fatal("entry was pruned before its window elapsed")
	}
	b.dedupe.prune(time.Now().Add(100 * time.Millisecond))
	if b.dedupe.size() != 0 {
		t.Fatalf("dedupe entries = %d, want 0", b.dedupe.size())
	}
	res, err := b.Publish("orders", []PublishMessage{{Value: []byte("a"), MsgID: "id"}})
	if err != nil {
		t.Fatal(err)
	}
	if res[0].Deduped || res[0].Offset != 1 {
		t.Fatalf("publish after the window: %+v", res[0])
	}
}

func TestReservedHeaderIsNeverTakenFromTheCaller(t *testing.T) {
	cfg := testConfig(t)
	cfg.AutoCreateTopics = true
	b := newTestBroker(t, cfg)
	forged := []logstore.Header{{Key: MsgIDHeader, Value: "forged"}, {Key: "trace", Value: "1"}}
	if _, err := b.Publish("orders", []PublishMessage{{Value: []byte("a"), Headers: forged}}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Publish("orders", []PublishMessage{{
		Value:   []byte("b"),
		Headers: []logstore.Header{{Key: MsgIDHeader, Value: "forged"}},
		MsgID:   "real",
	}}); err != nil {
		t.Fatal(err)
	}
	out, err := b.Consume(ConsumeRequest{Topic: "orders", Group: "g", Consumer: "c", MaxMessages: 10})
	if err != nil {
		t.Fatal(err)
	}
	if out.Messages[0].MsgID != "" {
		t.Fatalf("forged id was kept: %q", out.Messages[0].MsgID)
	}
	if len(out.Messages[0].Headers) != 1 || out.Messages[0].Headers[0].Key != "trace" {
		t.Fatalf("headers = %+v", out.Messages[0].Headers)
	}
	if out.Messages[1].MsgID != "real" {
		t.Fatalf("msg id = %q, want real", out.Messages[1].MsgID)
	}
}

func TestDeleteGroupRejectsInvalidTopicName(t *testing.T) {
	cfg := testConfig(t)
	cfg.AutoCreateTopics = true
	b := newTestBroker(t, cfg)
	if _, err := b.Publish("orders", []PublishMessage{{Value: []byte("a")}}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Consume(ConsumeRequest{Topic: "orders", Group: "g", Consumer: "c", MaxMessages: 1}); err != nil {
		t.Fatal(err)
	}
	if err := b.DeleteGroup("g", "../../escape"); !errors.Is(err, ErrInvalid) {
		t.Fatalf("DeleteGroup traversal error = %v, want ErrInvalid", err)
	}
	if err := b.DeleteGroup("g", "orders"); err != nil {
		t.Fatalf("DeleteGroup valid topic: %v", err)
	}
}
