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
)

// Subscription is a streaming consumer connection. The server pauses after
// each delivered batch until Ack or Nack is called or the visibility timeout
// expires.
type Subscription struct {
	conn   *websocket.Conn
	wmu    sync.Mutex
	events chan wireEvent
	fail   chan error
	closed chan struct{}
	once   sync.Once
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

// Subscribe opens the WebSocket consumer protocol and starts a session for the
// group. The returned Subscription must be closed by the caller.
func (c *Client) Subscribe(ctx context.Context, req ConsumeRequest) (*Subscription, error) {
	if req.Topic == "" || req.Group == "" || req.Consumer == "" {
		return nil, errors.New("client: subscribe needs topic, group and consumer")
	}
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
	sub := &Subscription{
		conn:   conn,
		events: make(chan wireEvent, wsEventBuffer),
		fail:   make(chan error, 1),
		closed: make(chan struct{}),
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
	if err := sub.write(cmd); err != nil {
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
	go sub.readLoop()
	return sub, nil
}

func (s *Subscription) readLoop() {
	defer close(s.events)
	for {
		ev, err := readEvent(s.conn)
		if err != nil {
			select {
			case s.fail <- err:
			default:
			}
			return
		}
		select {
		case s.events <- ev:
		case <-s.closed:
			return
		}
	}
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
	if err := s.conn.SetWriteDeadline(time.Now().Add(wsHandshakeTimeout)); err != nil {
		return fmt.Errorf("tinytunnel: websocket write: %w", err)
	}
	if err := s.conn.WriteJSON(cmd); err != nil {
		return fmt.Errorf("tinytunnel: websocket write: %w", err)
	}
	return nil
}

// Next waits for the next batch. A canceled ctx stops waiting but leaves the
// subscription usable; Close ends it for good. Control events (pong, ack
// confirmations) are skipped.
func (s *Subscription) Next(ctx context.Context) ([]Message, int64, error) {
	for {
		select {
		case <-ctx.Done():
			return nil, 0, ctx.Err()
		case <-s.closed:
			return nil, 0, errors.New("tinytunnel: subscription closed")
		case err, ok := <-s.fail:
			if ok && err != nil && !websocket.IsCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway) {
				return nil, 0, fmt.Errorf("tinytunnel: websocket read: %w", err)
			}
			return nil, 0, errors.New("tinytunnel: subscription closed")
		case ev, ok := <-s.events:
			if !ok {
				return nil, 0, errors.New("tinytunnel: subscription closed")
			}
			switch ev.Type {
			case "messages":
				msgs := make([]Message, len(ev.Messages))
				for i, m := range ev.Messages {
					msgs[i] = m.toMessage()
				}
				return msgs, ev.Lag, nil
			case "error":
				return nil, 0, &Error{Code: ev.Code, Message: ev.Message}
			default:
				// ready, subscribed, pong, ack and nack confirmations.
				continue
			}
		}
	}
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

// Close ends the subscription. It is safe to call more than once.
func (s *Subscription) Close() error {
	var err error
	s.once.Do(func() {
		close(s.closed)
		s.wmu.Lock()
		msg := websocket.FormatCloseMessage(websocket.CloseNormalClosure, "client closing")
		_ = s.conn.WriteControl(websocket.CloseMessage, msg, time.Now().Add(time.Second))
		s.wmu.Unlock()
		err = s.conn.Close()
	})
	return err
}
