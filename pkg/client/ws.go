package client

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

const (
	wsHandshakeTimeout = 10 * time.Second
	wsEventBuffer      = 16

	defaultReconnectDelay    = 500 * time.Millisecond
	defaultMaxReconnectDelay = 10 * time.Second
)

// ErrSubscriptionClosed is returned by Next once the subscription cannot
// deliver more messages: the caller closed it, or the reconnection budget was
// exhausted. A failed cause is wrapped so errors.Is still matches.
var ErrSubscriptionClosed = errors.New("tinytunnel: subscription closed")

// SubscriptionEvent reports a connection lifecycle change. It is delivered to
// SubscriptionOptions.OnEvent, which may run on an internal goroutine.
type SubscriptionEvent struct {
	// Type is one of: connected, subscribed, disconnected, reconnecting,
	// draining, closed.
	Type string
	// Attempt is the reconnection attempt that produced the event (1-based).
	Attempt int
	// Delay is how long the next reconnection attempt will wait.
	Delay time.Duration
	// Error is the failure that triggered a disconnect or a failed attempt.
	Error error
	// DrainTimeout is how long the broker will wait for in-flight acks.
	DrainTimeout time.Duration
}

// SubscriptionOptions controls a WebSocket subscription. The zero value keeps
// automatic reconnection disabled; use DefaultSubscriptionOptions to start from
// the recommended values.
type SubscriptionOptions struct {
	// Reconnect reopens the connection and re-subscribes after a disconnect,
	// resuming from the offsets the broker has committed.
	Reconnect bool
	// ReconnectDelay is the first backoff step. Defaults to 500ms.
	ReconnectDelay time.Duration
	// MaxReconnectDelay caps the exponential backoff. Defaults to 10s.
	MaxReconnectDelay time.Duration
	// MaxReconnectAttempts limits consecutive attempts. Zero means unlimited.
	MaxReconnectAttempts int
	// OnEvent observes connection lifecycle changes. It may run concurrently
	// with consumer calls and must not block for long.
	OnEvent func(SubscriptionEvent)
}

// DefaultSubscriptionOptions returns the recommended subscription options:
// automatic reconnection with exponential backoff from 500ms to 10s.
func DefaultSubscriptionOptions() SubscriptionOptions {
	return SubscriptionOptions{
		Reconnect:         true,
		ReconnectDelay:    defaultReconnectDelay,
		MaxReconnectDelay: defaultMaxReconnectDelay,
	}
}

func (o SubscriptionOptions) initialDelay() time.Duration {
	if o.ReconnectDelay <= 0 {
		return defaultReconnectDelay
	}
	return o.ReconnectDelay
}

func (o SubscriptionOptions) maxDelay() time.Duration {
	if o.MaxReconnectDelay <= 0 {
		return defaultMaxReconnectDelay
	}
	if o.MaxReconnectDelay < o.initialDelay() {
		return o.initialDelay()
	}
	return o.MaxReconnectDelay
}

// Subscription is a streaming consumer connection. The server pauses after
// each delivered batch until Ack or Nack is called or the visibility timeout
// expires.
type Subscription struct {
	client *Client
	req    ConsumeRequest
	opts   SubscriptionOptions

	ctx    context.Context
	cancel context.CancelFunc

	mu       sync.RWMutex
	conn     *websocket.Conn
	werr     error
	draining bool

	wmu sync.Mutex

	events chan wireEvent
	fail   chan error
	closed chan struct{}
	done   chan struct{}
	once   sync.Once
	// closeOnce makes Close idempotent; once guards the closed signal.
	closeOnce sync.Once
}

type wireEvent struct {
	Type            string        `json:"type"`
	Topic           string        `json:"topic"`
	Group           string        `json:"group"`
	Code            string        `json:"code"`
	Message         string        `json:"message"`
	Messages        []wireMessage `json:"messages"`
	Partitions      []int         `json:"partitions"`
	Lag             int64         `json:"lag"`
	CommittedOffset int64         `json:"committed_offset"`
	DrainTimeoutMs  int64         `json:"drain_timeout_ms"`
}

type wsCommand struct {
	Type        string  `json:"type"`
	Topic       string  `json:"topic,omitempty"`
	Group       string  `json:"group,omitempty"`
	Consumer    string  `json:"consumer,omitempty"`
	MaxMessages int     `json:"max_messages,omitempty"`
	WaitMs      int64   `json:"wait_ms,omitempty"`
	Partition   int     `json:"partition,omitempty"`
	Offsets     []int64 `json:"offsets,omitempty"`
	Requeue     bool    `json:"requeue,omitempty"`
	DelayMs     int64   `json:"delay_ms,omitempty"`
}

// Subscribe opens the WebSocket consumer protocol with automatic reconnection
// enabled. The returned Subscription must be closed by the caller.
func (c *Client) Subscribe(ctx context.Context, req ConsumeRequest) (*Subscription, error) {
	return c.SubscribeWithOptions(ctx, req, DefaultSubscriptionOptions())
}

// SubscribeWithOptions opens the WebSocket consumer protocol with the given
// options. Reconnection replays uncommitted messages: the server resumes from
// the committed offset of the group, so a batch that was not acked is
// redelivered after the connection is re-established.
func (c *Client) SubscribeWithOptions(ctx context.Context, req ConsumeRequest, opts SubscriptionOptions) (*Subscription, error) {
	if req.Topic == "" || req.Group == "" || req.Consumer == "" {
		return nil, errors.New("client: subscribe needs topic, group and consumer")
	}
	conn, err := c.openSubscription(ctx, req)
	if err != nil {
		return nil, err
	}

	subCtx, cancel := context.WithCancel(ctx)
	s := &Subscription{
		client: c,
		req:    req,
		opts:   opts,
		ctx:    subCtx,
		cancel: cancel,
		conn:   conn,
		events: make(chan wireEvent, wsEventBuffer),
		fail:   make(chan error, 1),
		closed: make(chan struct{}),
		done:   make(chan struct{}),
	}
	go s.readLoop(conn)
	go s.supervise()
	s.announce(0)
	return s, nil
}

// announce reports an established connection followed by a confirmed
// subscribe. attempt is 0 for the first connection and 1-based afterwards.
func (s *Subscription) announce(attempt int) {
	s.notify(SubscriptionEvent{Type: "connected", Attempt: attempt})
	s.notify(SubscriptionEvent{Type: "subscribed", Attempt: attempt})
}

// openSubscription dials the WebSocket endpoint and performs the ready +
// subscribe handshake.
func (c *Client) openSubscription(ctx context.Context, req ConsumeRequest) (*websocket.Conn, error) {
	u := *c.base
	switch u.Scheme {
	case "http":
		u.Scheme = "ws"
	case "https":
		u.Scheme = "wss"
	default:
		return nil, fmt.Errorf("client: cannot use scheme %q for websocket", u.Scheme)
	}
	u.Path = c.base.Path + "/v1/ws"
	u.RawQuery = ""

	dialer := websocket.Dialer{
		HandshakeTimeout: wsHandshakeTimeout,
		Proxy:            http.ProxyFromEnvironment,
	}
	header := http.Header{}
	header.Set("User-Agent", c.userAgent)
	if c.token != "" {
		header.Set("Authorization", "Bearer "+c.token)
	}
	conn, res, err := dialer.DialContext(ctx, u.String(), header)
	if err != nil {
		if res != nil {
			defer res.Body.Close()
			var raw [2048]byte
			n, _ := res.Body.Read(raw[:])
			if n > 0 {
				return nil, decodeError(res.StatusCode, raw[:n])
			}
			return nil, &Error{Status: res.StatusCode, Message: http.StatusText(res.StatusCode)}
		}
		return nil, fmt.Errorf("tinytunnel: websocket dial: %w", err)
	}

	// The server sends "ready" immediately after the upgrade.
	deadline := time.Now().Add(wsHandshakeTimeout)
	_ = conn.SetReadDeadline(deadline)
	ev, err := readEvent(conn)
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("tinytunnel: websocket handshake: %w", err)
	}
	if ev.Type != "ready" {
		conn.Close()
		return nil, fmt.Errorf("tinytunnel: unexpected websocket event %q", ev.Type)
	}
	cmd := wsCommand{
		Type:        "subscribe",
		Topic:       req.Topic,
		Group:       req.Group,
		Consumer:    req.Consumer,
		MaxMessages: req.MaxMessages,
		WaitMs:      req.MaxWait.Milliseconds(),
	}
	if req.Partition != nil {
		cmd.Partition = *req.Partition
	}
	if err := writeCommand(conn, cmd); err != nil {
		conn.Close()
		return nil, err
	}
	for {
		ev, err = readEvent(conn)
		if err != nil {
			conn.Close()
			return nil, fmt.Errorf("tinytunnel: websocket subscribe: %w", err)
		}
		if ev.Type == "subscribed" {
			break
		}
		if ev.Type == "error" {
			conn.Close()
			return nil, &Error{Code: ev.Code, Message: ev.Message}
		}
	}
	_ = conn.SetReadDeadline(time.Time{})
	return conn, nil
}

func writeCommand(conn *websocket.Conn, cmd wsCommand) error {
	if err := conn.SetWriteDeadline(time.Now().Add(wsHandshakeTimeout)); err != nil {
		return fmt.Errorf("tinytunnel: websocket write: %w", err)
	}
	if err := conn.WriteJSON(cmd); err != nil {
		return fmt.Errorf("tinytunnel: websocket write: %w", err)
	}
	return nil
}

func (s *Subscription) readLoop(conn *websocket.Conn) {
	for {
		ev, err := readEvent(conn)
		if err != nil {
			select {
			case s.fail <- err:
			default:
			}
			return
		}
		switch ev.Type {
		case "draining":
			s.mu.Lock()
			s.draining = true
			s.mu.Unlock()
			s.notify(SubscriptionEvent{Type: "draining", DrainTimeout: time.Duration(ev.DrainTimeoutMs) * time.Millisecond})
		case "error":
			s.notify(SubscriptionEvent{Type: "error", Error: &Error{Code: ev.Code, Message: ev.Message}})
		}
		select {
		case s.events <- ev:
		case <-s.closed:
			return
		}
	}
}

// supervise owns the connection lifecycle. It replaces the connection after a
// read failure, retrying with exponential backoff until the limit is reached,
// the caller closes the subscription, or the caller context ends.
func (s *Subscription) supervise() {
	defer close(s.done)
	for {
		select {
		case <-s.ctx.Done():
			s.shutdown(nil)
			return
		case err := <-s.fail:
			if s.ctx.Err() != nil {
				s.shutdown(nil)
				return
			}
			s.notify(SubscriptionEvent{Type: "disconnected", Error: err})
			if !s.opts.Reconnect {
				s.shutdown(fmt.Errorf("%w: websocket read: %v", ErrSubscriptionClosed, err))
				return
			}
			if !s.reconnectLoop(err) {
				return
			}
		}
	}
}

// reconnectLoop retries the connection with exponential backoff. It returns
// true when the connection was re-established, and false when the supervisor
// must stop because the caller ended the subscription or the budget ran out.
func (s *Subscription) reconnectLoop(cause error) bool {
	delay := s.opts.initialDelay()
	for attempt := 1; ; attempt++ {
		if s.ctx.Err() != nil {
			s.shutdown(nil)
			return false
		}
		if s.opts.MaxReconnectAttempts > 0 && attempt > s.opts.MaxReconnectAttempts {
			s.shutdown(fmt.Errorf("%w: reconnect gave up after %d attempts: %v", ErrSubscriptionClosed, attempt-1, cause))
			return false
		}
		s.notify(SubscriptionEvent{Type: "reconnecting", Attempt: attempt, Delay: delay, Error: cause})
		if !s.wait(delay) {
			s.shutdown(nil)
			return false
		}
		conn, err := s.client.openSubscription(s.ctx, s.req)
		if err == nil {
			s.setConn(conn)
			go s.readLoop(conn)
			s.announce(attempt)
			return true
		}
		cause = err
		delay *= 2
		if max := s.opts.maxDelay(); delay > max {
			delay = max
		}
	}
}

func (s *Subscription) wait(d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-s.ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (s *Subscription) notify(ev SubscriptionEvent) {
	if s.opts.OnEvent == nil {
		return
	}
	s.opts.OnEvent(ev)
}

func (s *Subscription) setConn(conn *websocket.Conn) {
	s.mu.Lock()
	s.conn = conn
	s.draining = false
	s.mu.Unlock()
}

func (s *Subscription) currentConn() *websocket.Conn {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.conn
}

// shutdown records the terminal cause, closes the live connection and
// releases every Next call. A nil cause means the caller ended the
// subscription.
func (s *Subscription) shutdown(err error) {
	s.mu.Lock()
	if s.werr == nil {
		s.werr = err
	}
	conn := s.conn
	s.conn = nil
	s.mu.Unlock()
	if conn != nil {
		_ = conn.Close()
	}
	s.once.Do(func() { close(s.closed) })
	s.notify(SubscriptionEvent{Type: "closed", Error: err})
}

func (s *Subscription) terminalError() error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.werr != nil {
		return s.werr
	}
	return ErrSubscriptionClosed
}

func readEvent(conn *websocket.Conn) (wireEvent, error) {
	var ev wireEvent
	if err := conn.ReadJSON(&ev); err != nil {
		return wireEvent{}, err
	}
	return ev, nil
}

func (s *Subscription) write(cmd wsCommand) error {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	conn := s.currentConn()
	if conn == nil {
		return errors.New("tinytunnel: subscription not connected")
	}
	return writeCommand(conn, cmd)
}

func toMessages(ev wireEvent) []Message {
	msgs := make([]Message, len(ev.Messages))
	for i, m := range ev.Messages {
		msgs[i] = m.toMessage()
	}
	return msgs
}

// Next waits for the next batch. A canceled ctx stops waiting but leaves the
// subscription usable; Close ends it for good. When automatic reconnection is
// enabled, a dropped connection is retried transparently and Next keeps
// waiting; batches that were not acknowledged are redelivered after the
// reconnect.
func (s *Subscription) Next(ctx context.Context) ([]Message, int64, error) {
	for {
		select {
		case <-ctx.Done():
			return nil, 0, ctx.Err()
		case ev := <-s.events:
			switch ev.Type {
			case "messages":
				return toMessages(ev), ev.Lag, nil
			case "error":
				return nil, 0, &Error{Code: ev.Code, Message: ev.Message}
			default:
				// ready, subscribed, unsubscribed, pong, ack, nack, extend and
				// draining are control events.
				continue
			}
		case <-s.done:
			// Deliver messages that were buffered before the connection ended,
			// then report the terminal state.
			for {
				select {
				case ev := <-s.events:
					if ev.Type == "messages" {
						return toMessages(ev), ev.Lag, nil
					}
					if ev.Type == "error" {
						return nil, 0, &Error{Code: ev.Code, Message: ev.Message}
					}
				default:
					return nil, 0, s.terminalError()
				}
			}
		}
	}
}

// Draining reports whether the broker announced that it is shutting down on
// the current connection.
func (s *Subscription) Draining() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.draining
}

// Ack confirms a batch on one partition.
func (s *Subscription) Ack(topic, group string, partition int, offsets ...int64) error {
	if len(offsets) == 0 {
		return errors.New("client: offsets cannot be empty")
	}
	return s.write(wsCommand{Type: "ack", Topic: topic, Group: group, Partition: partition, Offsets: offsets})
}

// Nack rejects a batch on one partition.
func (s *Subscription) Nack(topic, group string, partition int, requeue bool, offsets ...int64) error {
	return s.NackWithDelay(topic, group, partition, 0, requeue, offsets...)
}

// NackWithDelay rejects a batch and postpones the redelivery by delay.
func (s *Subscription) NackWithDelay(topic, group string, partition int, delay time.Duration, requeue bool, offsets ...int64) error {
	if len(offsets) == 0 {
		return errors.New("client: offsets cannot be empty")
	}
	return s.write(wsCommand{Type: "nack", Topic: topic, Group: group, Partition: partition, Offsets: offsets, Requeue: requeue, DelayMs: delay.Milliseconds()})
}

// Extend renews the visibility timeout of a batch without acknowledging it.
func (s *Subscription) Extend(topic, group string, partition int, offsets ...int64) error {
	if len(offsets) == 0 {
		return errors.New("client: offsets cannot be empty")
	}
	return s.write(wsCommand{Type: "extend", Topic: topic, Group: group, Partition: partition, Offsets: offsets})
}

// Close ends the subscription. It is safe to call more than once; later calls
// return nil.
func (s *Subscription) Close() error {
	var err error
	s.closeOnce.Do(func() {
		s.cancel()
		conn := s.currentConn()
		if conn == nil {
			return
		}
		s.wmu.Lock()
		msg := websocket.FormatCloseMessage(websocket.CloseNormalClosure, "client closing")
		_ = conn.WriteControl(websocket.CloseMessage, msg, time.Now().Add(time.Second))
		s.wmu.Unlock()
		err = conn.Close()
	})
	return err
}
