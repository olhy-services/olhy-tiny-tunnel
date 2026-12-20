package api

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/gorilla/websocket"

	"github.com/olhy-services/olhy-tiny-tunnel/internal/broker"
	"github.com/olhy-services/olhy-tiny-tunnel/internal/config"
)

const (
	wsWriteTimeout = 10 * time.Second
	wsReadTimeout  = 90 * time.Second
	wsPingInterval = 30 * time.Second
)

type wsCommand struct {
	Type        string  `json:"type"`
	Topic       string  `json:"topic"`
	Group       string  `json:"group"`
	Consumer    string  `json:"consumer"`
	MaxMessages int     `json:"max_messages"`
	WaitMs      int64   `json:"wait_ms"`
	Partition   int     `json:"partition"`
	Offsets     []int64 `json:"offsets"`
	Requeue     bool    `json:"requeue"`
	DelayMs     int64   `json:"delay_ms"`
}

type wsEvent struct {
	Type            string       `json:"type"`
	Topic           string       `json:"topic,omitempty"`
	Group           string       `json:"group,omitempty"`
	Code            string       `json:"code,omitempty"`
	Message         string       `json:"message,omitempty"`
	Messages        []apiMessage `json:"messages,omitempty"`
	Partitions      []int        `json:"partitions,omitempty"`
	Lag             int64        `json:"lag,omitempty"`
	AckPartition    int          `json:"partition,omitempty"`
	CommittedOffset int64        `json:"committed_offset,omitempty"`
	DrainTimeoutMs  int64        `json:"drain_timeout_ms,omitempty"`
}

// wsOffset identifies one delivered message inside a WebSocket session.
type wsOffset struct {
	partition int
	offset    int64
}

type wsResult struct {
	res broker.ConsumeResult
	err error
}

type wsSession struct {
	cancel context.CancelFunc
	resume chan struct{}
	done   chan struct{}
}

// websocket is the streaming consumer protocol. Browsers cannot set an
// Authorization header on a WebSocket, so this endpoint also accepts the key as
// a query parameter. Access logs deliberately omit query strings.
func (s *Server) websocket(w http.ResponseWriter, r *http.Request) {
	s.wsWG.Add(1)
	defer s.wsWG.Done()

	role := config.RoleAdmin
	actor := "anonymous"
	if s.keys.Enabled() {
		ip := s.clientIP(r)
		if !s.failures.allow(ip) {
			w.Header().Set("Retry-After", "60")
			writeError(w, http.StatusTooManyRequests, "rate_limited", "too many failed authentication attempts, try again later")
			return
		}
		token := bearerToken(r)
		if token == "" {
			token = strings.TrimSpace(r.URL.Query().Get("token"))
		}
		authedRole, authedActor := s.keys.Authenticate(token)
		if !authedRole.Valid() {
			s.failures.fail(ip)
			w.Header().Set("WWW-Authenticate", `Bearer realm="olhy-tiny-tunnel"`)
			writeError(w, http.StatusUnauthorized, "unauthorized", "missing or invalid API key")
			return
		}
		s.failures.success(ip)
		role, actor = authedRole, authedActor
	}
	if role.Level() < config.RoleRead.Level() {
		writeError(w, http.StatusForbidden, "forbidden", "read role required")
		return
	}
	if s.draining.Load() {
		writeError(w, http.StatusServiceUnavailable, "draining", "broker is shutting down")
		return
	}

	conn, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		// Upgrade already wrote an HTTP error.
		s.logger.Warn("websocket upgrade failed", "error", err, "actor", actor)
		return
	}
	defer conn.Close()
	s.broker.WSOpened()
	defer s.broker.WSClosed()

	conn.SetReadLimit(1 << 20)
	_ = conn.SetReadDeadline(time.Now().Add(wsReadTimeout))
	conn.SetPongHandler(func(string) error {
		return conn.SetReadDeadline(time.Now().Add(wsReadTimeout))
	})

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()

	commands := make(chan wsCommand, 8)
	readErr := make(chan error, 1)
	go func() {
		defer close(commands)
		for {
			var cmd wsCommand
			if err := conn.ReadJSON(&cmd); err != nil {
				readErr <- err
				return
			}
			select {
			case commands <- cmd:
			case <-ctx.Done():
				return
			}
		}
	}()

	write := func(ev wsEvent) bool {
		if err := conn.SetWriteDeadline(time.Now().Add(wsWriteTimeout)); err != nil {
			return false
		}
		if err := conn.WriteJSON(ev); err != nil {
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				s.broker.RecordWSSlowConsumer()
			}
			return false
		}
		return true
	}

	if !write(wsEvent{Type: "ready"}) {
		return
	}

	var session *wsSession
	sessionTopic, sessionGroup := "", ""
	results := make(chan wsResult, 1)
	pending := make(map[wsOffset]struct{})
	stopFetch := func() {
		if session == nil {
			return
		}
		session.cancel()
		<-session.done
	}
	stopSession := func() {
		if session == nil {
			return
		}
		stopFetch()
		session = nil
		sessionTopic, sessionGroup = "", ""
	}
	clearPending := func() { pending = make(map[wsOffset]struct{}) }
	defer stopSession()

	draining := false
	var drainTimer *time.Timer
	var drainC <-chan time.Time
	// drainCh is closed (not sent to), so the signal is detached after the
	// first reception; otherwise the select would spin on a closed channel.
	drainSignal := s.drainCh
	defer func() {
		if drainTimer != nil {
			drainTimer.Stop()
		}
	}()
	// closeGoingAway ends a drained connection with a close handshake so
	// clients can tell a planned shutdown from a network failure.
	closeGoingAway := func() {
		msg := websocket.FormatCloseMessage(websocket.CloseGoingAway, "draining")
		_ = conn.WriteControl(websocket.CloseMessage, msg, time.Now().Add(wsWriteTimeout))
	}

	ping := time.NewTicker(wsPingInterval)
	defer ping.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-drainSignal:
			drainSignal = nil
			// Stop fetching new batches but keep the connection open so the
			// client can acknowledge what it already received.
			draining = true
			stopFetch()
			if !write(wsEvent{Type: "draining", DrainTimeoutMs: s.cfg.DrainTimeout.Milliseconds()}) {
				return
			}
			if len(pending) == 0 || s.cfg.DrainTimeout <= 0 {
				closeGoingAway()
				return
			}
			drainTimer = time.NewTimer(s.cfg.DrainTimeout)
			drainC = drainTimer.C
		case <-drainC:
			closeGoingAway()
			return
		case err := <-readErr:
			if !isNormalClose(err) {
				s.logger.Debug("websocket closed", "error", err, "actor", actor)
			}
			return
		case <-ping.C:
			if err := conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(wsWriteTimeout)); err != nil {
				return
			}
		case cmd, ok := <-commands:
			if !ok {
				return
			}
			if draining && cmd.Type == "subscribe" {
				if !write(wsEvent{Type: "error", Code: "draining", Message: "broker is shutting down"}) {
					return
				}
				continue
			}
			switch cmd.Type {
			case "subscribe":
				stopSession()
				clearPending()
				req, code, msg := s.wsSubscribeRequest(cmd)
				if code != "" {
					if !write(wsEvent{Type: "error", Code: code, Message: msg}) {
						return
					}
					continue
				}
				session = newWSSession(ctx, s, req, results)
				sessionTopic, sessionGroup = req.Topic, req.Group
				if !write(wsEvent{Type: "subscribed", Topic: cmd.Topic, Group: cmd.Group}) {
					return
				}
			case "unsubscribe":
				stopSession()
				clearPending()
				if !write(wsEvent{Type: "unsubscribed"}) {
					return
				}
				if draining {
					return
				}
			case "ack", "nack", "extend":
				if session == nil {
					if !write(wsEvent{Type: "error", Code: "not_subscribed", Message: "subscribe before acknowledging messages"}) {
						return
					}
					continue
				}
				if cmd.Topic != sessionTopic || cmd.Group != sessionGroup {
					if !write(wsEvent{Type: "error", Code: "invalid_request", Message: "topic and group must match the active subscription"}) {
						return
					}
					continue
				}
				if len(cmd.Offsets) == 0 {
					if !write(wsEvent{Type: "error", Code: "invalid_request", Message: "offsets cannot be empty"}) {
						return
					}
					continue
				}
				var commit int64
				var err error
				switch cmd.Type {
				case "ack":
					commit, err = s.broker.Ack(cmd.Group, cmd.Topic, cmd.Partition, cmd.Offsets)
				case "nack":
					if cmd.DelayMs < 0 || cmd.DelayMs > 3600000 {
						if !write(wsEvent{Type: "error", Code: "invalid_request", Message: "delay_ms must be between 0 and 3600000"}) {
							return
						}
						continue
					}
					commit, err = s.broker.Nack(cmd.Group, cmd.Topic, cmd.Partition, cmd.Offsets, cmd.Requeue, time.Duration(cmd.DelayMs)*time.Millisecond)
				default:
					commit, err = s.broker.Extend(cmd.Group, cmd.Topic, cmd.Partition, cmd.Offsets)
				}
				if err != nil {
					if !write(wsEvent{Type: "error", Code: "ack_failed", Message: err.Error()}) {
						return
					}
					continue
				}
				if cmd.Type != "extend" {
					for _, off := range cmd.Offsets {
						delete(pending, wsOffset{partition: cmd.Partition, offset: off})
					}
				}
				select {
				case session.resume <- struct{}{}:
				default:
				}
				if !write(wsEvent{Type: cmd.Type, Topic: cmd.Topic, AckPartition: cmd.Partition, CommittedOffset: commit}) {
					return
				}
				if draining && len(pending) == 0 {
					closeGoingAway()
					return
				}
			case "ping":
				if !write(wsEvent{Type: "pong"}) {
					return
				}
			default:
				if !write(wsEvent{Type: "error", Code: "unknown_command", Message: "unknown command type " + cmd.Type}) {
					return
				}
			}
		case res := <-results:
			if draining {
				continue
			}
			if res.err != nil {
				if errors.Is(res.err, context.Canceled) {
					continue
				}
				if !write(wsEvent{Type: "error", Code: "consume_failed", Message: res.err.Error()}) {
					return
				}
				continue
			}
			if len(res.res.Messages) == 0 {
				continue
			}
			ev := wsEvent{
				Type:       "messages",
				Topic:      res.res.Messages[0].Topic,
				Partitions: res.res.Partitions,
				Lag:        res.res.Lag,
				Messages:   make([]apiMessage, 0, len(res.res.Messages)),
			}
			for _, m := range res.res.Messages {
				pending[wsOffset{partition: m.Partition, offset: m.Offset}] = struct{}{}
				ev.Messages = append(ev.Messages, messageToAPI(m))
			}
			if !write(ev) {
				return
			}
		}
	}
}

func (s *Server) wsSubscribeRequest(cmd wsCommand) (broker.ConsumeRequest, string, string) {
	if strings.TrimSpace(cmd.Topic) == "" {
		return broker.ConsumeRequest{}, "invalid_request", "topic is required"
	}
	if strings.TrimSpace(cmd.Group) == "" {
		return broker.ConsumeRequest{}, "invalid_request", "group is required"
	}
	if strings.TrimSpace(cmd.Consumer) == "" {
		return broker.ConsumeRequest{}, "invalid_request", "consumer is required"
	}
	max := cmd.MaxMessages
	if max == 0 {
		max = 10
	}
	if max < 1 || max > 1000 {
		return broker.ConsumeRequest{}, "invalid_request", "max_messages must be between 1 and 1000"
	}
	if cmd.WaitMs < 0 || cmd.WaitMs > 30000 {
		return broker.ConsumeRequest{}, "invalid_request", "wait_ms must be between 0 and 30000"
	}
	return broker.ConsumeRequest{
		Topic:       cmd.Topic,
		Group:       cmd.Group,
		Consumer:    cmd.Consumer,
		MaxMessages: max,
		MaxWait:     time.Duration(cmd.WaitMs) * time.Millisecond,
	}, "", ""
}

// newWSSession starts a consume loop that pauses after each delivered batch
// until the client acknowledges it or the visibility timeout expires.
func newWSSession(parent context.Context, s *Server, req broker.ConsumeRequest, results chan<- wsResult) *wsSession {
	ctx, cancel := context.WithCancel(parent)
	sess := &wsSession{
		cancel: cancel,
		resume: make(chan struct{}, 1),
		done:   make(chan struct{}),
	}
	go func() {
		defer close(sess.done)
		defer cancel()
		for {
			if ctx.Err() != nil {
				return
			}
			res, err := s.broker.ConsumeContext(ctx, req)
			if err != nil {
				if ctx.Err() != nil || errors.Is(err, context.Canceled) {
					return
				}
				select {
				case results <- wsResult{err: err}:
				case <-ctx.Done():
				}
				continue
			}
			if len(res.Messages) == 0 {
				// Avoid a busy loop when the consumer asked for wait_ms = 0.
				if req.MaxWait <= 0 {
					select {
					case <-time.After(200 * time.Millisecond):
					case <-ctx.Done():
						return
					}
				}
				continue
			}
			select {
			case results <- wsResult{res: res}:
			case <-ctx.Done():
				return
			}
			timer := time.NewTimer(s.cfg.VisibilityTimeout)
			select {
			case <-sess.resume:
				timer.Stop()
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return
			}
		}
	}()
	return sess
}

func isNormalClose(err error) bool {
	if err == nil {
		return true
	}
	if websocket.IsCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway, websocket.CloseNoStatusReceived) {
		return true
	}
	return errors.Is(err, context.Canceled)
}
