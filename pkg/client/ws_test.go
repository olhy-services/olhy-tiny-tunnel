package client_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/olhy-services/olhy-tiny-tunnel/internal/api"
	"github.com/olhy-services/olhy-tiny-tunnel/internal/audit"
	"github.com/olhy-services/olhy-tiny-tunnel/internal/auth"
	"github.com/olhy-services/olhy-tiny-tunnel/internal/broker"
	"github.com/olhy-services/olhy-tiny-tunnel/internal/config"
	"github.com/olhy-services/olhy-tiny-tunnel/pkg/client"
)

// connDropper remembers the client side of every proxied connection so a test
// can drop them and exercise the reconnect path against a real broker.
type connDropper struct {
	mu    sync.Mutex
	conns []net.Conn
}

func (d *connDropper) track(c net.Conn) {
	d.mu.Lock()
	d.conns = append(d.conns, c)
	d.mu.Unlock()
}

func (d *connDropper) drop() {
	d.mu.Lock()
	conns := d.conns
	d.conns = nil
	d.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
}

// tcpProxy forwards a local listener to backend and returns its address.
func tcpProxy(t *testing.T, backend string) (string, *connDropper) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	d := &connDropper{}
	go func() {
		for {
			front, err := ln.Accept()
			if err != nil {
				return
			}
			back, err := net.Dial("tcp", backend)
			if err != nil {
				_ = front.Close()
				continue
			}
			d.track(front)
			go func() {
				done := make(chan struct{}, 2)
				go func() {
					_, _ = io.Copy(back, front)
					_ = back.Close()
					done <- struct{}{}
				}()
				go func() {
					_, _ = io.Copy(front, back)
					_ = front.Close()
					done <- struct{}{}
				}()
				<-done
				<-done
			}()
		}
	}()
	t.Cleanup(func() { _ = ln.Close() })
	return ln.Addr().String(), d
}

type testEnv struct {
	addr   string
	drop   *connDropper
	cfg    config.Config
	broker *broker.Broker
	api    *api.Server
}

func newEnv(t *testing.T) *testEnv {
	t.Helper()
	cfg := config.Default()
	cfg.DataDir = t.TempDir()
	cfg.Version = "test"
	cfg.AutoCreateTopics = true
	cfg.Fsync = "never"
	cfg.DefaultPartitions = 1
	cfg.VisibilityTimeout = 150 * time.Millisecond
	cfg.DrainTimeout = 300 * time.Millisecond
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	b, err := broker.New(cfg, logger)
	if err != nil {
		t.Fatalf("broker: %v", err)
	}
	keys, err := auth.New(cfg.DataDir, nil)
	if err != nil {
		t.Fatalf("auth: %v", err)
	}
	auditLog, err := audit.Open(cfg.DataDir, 100)
	if err != nil {
		t.Fatalf("audit: %v", err)
	}
	apiSrv := api.New(cfg, b, keys, auditLog, logger)
	backend := httptest.NewServer(apiSrv.Handler())
	t.Cleanup(func() {
		backend.Close()
		_ = auditLog.Close()
		_ = b.Close()
	})
	addr, drop := tcpProxy(t, backend.Listener.Addr().String())
	return &testEnv{addr: addr, drop: drop, cfg: cfg, broker: b, api: apiSrv}
}

func newClient(t *testing.T, e *testEnv) *client.Client {
	t.Helper()
	c, err := client.New(client.Options{Address: "http://" + e.addr})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func fastOptions(events chan<- client.SubscriptionEvent) client.SubscriptionOptions {
	opts := client.DefaultSubscriptionOptions()
	opts.ReconnectDelay = 10 * time.Millisecond
	opts.MaxReconnectDelay = 40 * time.Millisecond
	opts.OnEvent = func(ev client.SubscriptionEvent) { events <- ev }
	return opts
}

func waitFor(t *testing.T, events <-chan client.SubscriptionEvent, typ string, minAttempt int) client.SubscriptionEvent {
	t.Helper()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	for {
		select {
		case ev := <-events:
			if ev.Type == typ && ev.Attempt >= minAttempt {
				return ev
			}
		case <-timer.C:
			t.Fatalf("timed out waiting for a %q event", typ)
		}
	}
}

func waitCommitted(t *testing.T, ctx context.Context, c *client.Client, want int64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		group, err := c.Group(ctx, "stream", "g")
		if err != nil {
			t.Fatal(err)
		}
		if len(group.Partitions) == 1 && group.Partitions[0].Committed == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("committed offset = %+v, want %d", group.Partitions, want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestSubscriptionReconnects(t *testing.T) {
	e := newEnv(t)
	c := newClient(t, e)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	events := make(chan client.SubscriptionEvent, 64)
	sub, err := c.SubscribeWithOptions(ctx, client.ConsumeRequest{
		Topic: "stream", Group: "g", Consumer: "c1", MaxMessages: 10, MaxWait: time.Second,
	}, fastOptions(events))
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	waitFor(t, events, "subscribed", 0)

	if _, err := c.Publish(ctx, "stream", client.PublishMessage{Value: []byte("one")}); err != nil {
		t.Fatal(err)
	}
	batch, _, err := sub.Next(ctx)
	if err != nil || len(batch) != 1 || string(batch[0].Value) != "one" {
		t.Fatalf("first batch = %+v, %v", batch, err)
	}
	if err := sub.Ack("stream", "g", batch[0].Partition, batch[0].Offset); err != nil {
		t.Fatal(err)
	}
	// Wait for the commit before dropping the connection, so the reconnect
	// resumes after this message instead of redelivering it.
	waitCommitted(t, ctx, c, 1)

	e.drop.drop()
	waitFor(t, events, "disconnected", 0)
	reconnecting := waitFor(t, events, "reconnecting", 1)
	if reconnecting.Delay <= 0 || reconnecting.Error == nil {
		t.Fatalf("reconnecting event = %+v", reconnecting)
	}
	waitFor(t, events, "subscribed", 1)

	if _, err := c.Publish(ctx, "stream", client.PublishMessage{Value: []byte("two")}); err != nil {
		t.Fatal(err)
	}
	next, _, err := sub.Next(ctx)
	if err != nil || len(next) != 1 || string(next[0].Value) != "two" || next[0].Offset != 1 {
		t.Fatalf("batch after reconnect = %+v, %v", next, err)
	}
}

func TestSubscriptionRedeliversUnackedAfterReconnect(t *testing.T) {
	e := newEnv(t)
	c := newClient(t, e)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	events := make(chan client.SubscriptionEvent, 64)
	sub, err := c.SubscribeWithOptions(ctx, client.ConsumeRequest{
		Topic: "stream", Group: "g", Consumer: "c1", MaxMessages: 10, MaxWait: time.Second,
	}, fastOptions(events))
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	waitFor(t, events, "subscribed", 0)

	if _, err := c.Publish(ctx, "stream", client.PublishMessage{Value: []byte("unacked")}); err != nil {
		t.Fatal(err)
	}
	batch, _, err := sub.Next(ctx)
	if err != nil || len(batch) != 1 {
		t.Fatalf("first batch = %+v, %v", batch, err)
	}

	// The message is never acknowledged: the reconnect resumes from the
	// committed offset and the broker delivers it again once the visibility
	// timeout expires.
	e.drop.drop()
	waitFor(t, events, "subscribed", 1)
	redelivered, _, err := sub.Next(ctx)
	if err != nil || len(redelivered) != 1 {
		t.Fatalf("redelivered batch = %+v, %v", redelivered, err)
	}
	if redelivered[0].Offset != batch[0].Offset || string(redelivered[0].Value) != "unacked" || redelivered[0].Attempts != 1 {
		t.Fatalf("redelivered message = %+v", redelivered[0])
	}
}

func TestSubscriptionReportsDraining(t *testing.T) {
	e := newEnv(t)
	c := newClient(t, e)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	events := make(chan client.SubscriptionEvent, 64)
	opts := fastOptions(events)
	opts.MaxReconnectAttempts = 1
	sub, err := c.SubscribeWithOptions(ctx, client.ConsumeRequest{
		Topic: "stream", Group: "g", Consumer: "c1", MaxMessages: 10, MaxWait: time.Second,
	}, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	waitFor(t, events, "subscribed", 0)

	e.api.SetDraining()
	draining := waitFor(t, events, "draining", 0)
	if draining.DrainTimeout != e.cfg.DrainTimeout {
		t.Fatalf("draining event = %+v", draining)
	}
	if !sub.Draining() {
		t.Fatal("subscription should report draining")
	}

	// The broker refuses new WebSocket connections while draining, so the
	// reconnect budget is exhausted and Next reports a closed subscription.
	_, _, err = sub.Next(ctx)
	if !errors.Is(err, client.ErrSubscriptionClosed) {
		t.Fatalf("Next after draining = %v", err)
	}
	waitFor(t, events, "closed", 0)
}

func TestSubscribeRejectsInvalidRequest(t *testing.T) {
	e := newEnv(t)
	c := newClient(t, e)
	if _, err := c.Subscribe(context.Background(), client.ConsumeRequest{Topic: "stream"}); err == nil ||
		!strings.Contains(err.Error(), "topic, group and consumer") {
		t.Fatalf("expected a validation error, got %v", err)
	}
}
