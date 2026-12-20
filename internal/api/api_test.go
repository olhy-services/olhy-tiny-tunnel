package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/olhy-services/olhy-tiny-tunnel/internal/api"
	"github.com/olhy-services/olhy-tiny-tunnel/internal/audit"
	"github.com/olhy-services/olhy-tiny-tunnel/internal/auth"
	"github.com/olhy-services/olhy-tiny-tunnel/internal/broker"
	"github.com/olhy-services/olhy-tiny-tunnel/internal/config"
)

type testEnv struct {
	server *httptest.Server
	broker *broker.Broker
	api    *api.Server
	cfg    config.Config
}

func newEnv(t *testing.T, keys []config.EnvKey) *testEnv {
	t.Helper()
	cfg := config.Default()
	cfg.DataDir = t.TempDir()
	cfg.Version = "test"
	cfg.AutoCreateTopics = true
	cfg.Fsync = "never"
	cfg.VisibilityTimeout = 300 * time.Millisecond
	cfg.MaxAttempts = 2
	cfg.DefaultPartitions = 2
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	b, err := broker.New(cfg, logger)
	if err != nil {
		t.Fatalf("broker: %v", err)
	}
	keysMgr, err := auth.New(cfg.DataDir, keys)
	if err != nil {
		t.Fatalf("auth: %v", err)
	}
	auditLog, err := audit.Open(cfg.DataDir, 1000)
	if err != nil {
		t.Fatalf("audit: %v", err)
	}
	server := api.New(cfg, b, keysMgr, auditLog, logger)
	srv := httptest.NewServer(server.Handler())
	t.Cleanup(func() {
		srv.Close()
		_ = auditLog.Close()
		_ = b.Close()
	})
	return &testEnv{server: srv, broker: b, api: server, cfg: cfg}
}

type apiError struct {
	Error struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

func (e *testEnv) do(t *testing.T, method, path, token string, body, out any) int {
	t.Helper()
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal body: %v", err)
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, e.server.URL+path, reader)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	if out != nil && len(bytes.TrimSpace(raw)) > 0 {
		if err := json.Unmarshal(raw, out); err != nil {
			t.Fatalf("%s %s: decode %q: %v", method, path, raw, err)
		}
	}
	return res.StatusCode
}

type wireMessage struct {
	Topic     string    `json:"topic"`
	Partition int       `json:"partition"`
	Offset    int64     `json:"offset"`
	Timestamp time.Time `json:"timestamp"`
	MsgID     string    `json:"msg_id"`
	Key       string    `json:"key"`
	Value     string    `json:"value"`
	Headers   []struct {
		Key   string `json:"key"`
		Value string `json:"value"`
	} `json:"headers"`
	Attempts int `json:"attempts"`
}

type consumeResponse struct {
	Messages   []wireMessage `json:"messages"`
	Partitions []int         `json:"partitions"`
	Lag        int64         `json:"lag"`
}

type topicResponse struct {
	Meta struct {
		Name       string `json:"name"`
		Partitions int    `json:"partitions"`
	} `json:"meta"`
	Messages   int64 `json:"messages"`
	Partitions []struct {
		Partition    int   `json:"partition"`
		OldestOffset int64 `json:"oldest_offset"`
		NextOffset   int64 `json:"next_offset"`
		Messages     int64 `json:"messages"`
	} `json:"partitions"`
}

func publish(t *testing.T, e *testEnv, topic string, values ...string) {
	t.Helper()
	msgs := make([]map[string]string, len(values))
	for i, v := range values {
		msgs[i] = map[string]string{"value": v}
	}
	status := e.do(t, http.MethodPost, "/v1/topics/"+topic+"/messages", "", map[string]any{"messages": msgs}, nil)
	if status != http.StatusCreated {
		t.Fatalf("publish status = %d", status)
	}
}

func TestPublishConsumeAck(t *testing.T) {
	e := newEnv(t, nil)
	publish(t, e, "orders", "first", "second")

	var res consumeResponse
	status := e.do(t, http.MethodPost, "/v1/topics/orders/consume", "", map[string]any{
		"group":        "workers",
		"consumer":     "w1",
		"max_messages": 10,
		"max_wait_ms":  0,
	}, &res)
	if status != http.StatusOK {
		t.Fatalf("consume status = %d", status)
	}
	if len(res.Messages) != 2 {
		t.Fatalf("got %d messages, want 2", len(res.Messages))
	}
	if res.Lag != 0 {
		t.Fatalf("lag = %d, want 0", res.Lag)
	}

	byPartition := map[int][]int64{}
	for _, m := range res.Messages {
		byPartition[m.Partition] = append(byPartition[m.Partition], m.Offset)
	}
	for partition, offsets := range byPartition {
		var ack struct {
			Committed int64 `json:"committed_offset"`
		}
		status = e.do(t, http.MethodPost, "/v1/topics/orders/groups/workers/ack", "", map[string]any{
			"partition": partition,
			"offsets":   offsets,
		}, &ack)
		if status != http.StatusOK {
			t.Fatalf("ack status = %d", status)
		}
	}

	var group struct {
		TotalLag int64 `json:"total_lag"`
		Inflight int   `json:"inflight"`
	}
	status = e.do(t, http.MethodGet, "/v1/topics/orders/groups/workers", "", nil, &group)
	if status != http.StatusOK {
		t.Fatalf("group status = %d", status)
	}
	if group.TotalLag != 0 || group.Inflight != 0 {
		t.Fatalf("group lag=%d inflight=%d, want 0/0", group.TotalLag, group.Inflight)
	}

	var read struct {
		Messages []wireMessage `json:"messages"`
	}
	status = e.do(t, http.MethodGet, "/v1/topics/orders/messages?partition=0&offset=earliest&limit=10", "", nil, &read)
	if status != http.StatusOK {
		t.Fatalf("read status = %d", status)
	}
}

func TestConsumeWaitsForNewMessages(t *testing.T) {
	e := newEnv(t, nil)
	done := make(chan consumeResponse, 1)
	go func() {
		var res consumeResponse
		body := map[string]any{"group": "late", "consumer": "c1", "max_messages": 5, "max_wait_ms": 3000}
		raw, _ := json.Marshal(body)
		req, _ := http.NewRequest(http.MethodPost, e.server.URL+"/v1/topics/late/consume", bytes.NewReader(raw))
		req.Header.Set("Content-Type", "application/json")
		res2, err := http.DefaultClient.Do(req)
		if err == nil {
			_ = json.NewDecoder(res2.Body).Decode(&res)
			res2.Body.Close()
		}
		done <- res
	}()
	time.Sleep(150 * time.Millisecond)
	publish(t, e, "late", "wake")
	select {
	case res := <-done:
		if len(res.Messages) != 1 || res.Messages[0].Value != "wake" {
			t.Fatalf("long poll returned %+v", res.Messages)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("long poll did not return")
	}
}

func TestExtendEndpointKeepsMessageInflight(t *testing.T) {
	e := newEnv(t, nil)
	publish(t, e, "slow", "work")

	var first consumeResponse
	e.do(t, http.MethodPost, "/v1/topics/slow/consume", "", map[string]any{
		"group": "g", "consumer": "c", "max_messages": 1, "max_wait_ms": 0,
	}, &first)
	if len(first.Messages) != 1 {
		t.Fatalf("first consume: %+v", first)
	}
	m := first.Messages[0]

	time.Sleep(200 * time.Millisecond)
	if status := e.do(t, http.MethodPost, "/v1/topics/slow/groups/g/extend", "", map[string]any{
		"partition": m.Partition, "offsets": []int64{m.Offset},
	}, nil); status != http.StatusOK {
		t.Fatalf("extend status = %d", status)
	}
	// Past the original visibility deadline, but not past the renewed one.
	time.Sleep(200 * time.Millisecond)
	var empty consumeResponse
	e.do(t, http.MethodPost, "/v1/topics/slow/consume", "", map[string]any{
		"group": "g", "consumer": "c", "max_messages": 1, "max_wait_ms": 0,
	}, &empty)
	if len(empty.Messages) != 0 {
		t.Fatalf("message was redelivered before the renewed deadline: %+v", empty)
	}

	time.Sleep(350 * time.Millisecond)
	var again consumeResponse
	e.do(t, http.MethodPost, "/v1/topics/slow/consume", "", map[string]any{
		"group": "g", "consumer": "c", "max_messages": 1, "max_wait_ms": 0,
	}, &again)
	if len(again.Messages) != 1 || again.Messages[0].Attempts != 1 {
		t.Fatalf("extended message was not redelivered: %+v", again)
	}
}

func TestNackWithDelay(t *testing.T) {
	e := newEnv(t, nil)
	publish(t, e, "delayed", "retry-me")

	var first consumeResponse
	e.do(t, http.MethodPost, "/v1/topics/delayed/consume", "", map[string]any{
		"group": "g", "consumer": "c", "max_messages": 1, "max_wait_ms": 0,
	}, &first)
	if len(first.Messages) != 1 {
		t.Fatalf("first consume: %+v", first)
	}
	m := first.Messages[0]
	if status := e.do(t, http.MethodPost, "/v1/topics/delayed/groups/g/nack", "", map[string]any{
		"partition": m.Partition, "offsets": []int64{m.Offset}, "requeue": true, "delay_ms": 150,
	}, nil); status != http.StatusOK {
		t.Fatalf("nack status = %d", status)
	}

	var early consumeResponse
	e.do(t, http.MethodPost, "/v1/topics/delayed/consume", "", map[string]any{
		"group": "g", "consumer": "c", "max_messages": 1, "max_wait_ms": 0,
	}, &early)
	if len(early.Messages) != 0 {
		t.Fatalf("delayed nack was delivered too early: %+v", early)
	}

	time.Sleep(200 * time.Millisecond)
	var later consumeResponse
	e.do(t, http.MethodPost, "/v1/topics/delayed/consume", "", map[string]any{
		"group": "g", "consumer": "c", "max_messages": 1, "max_wait_ms": 0,
	}, &later)
	if len(later.Messages) != 1 || later.Messages[0].Attempts != 1 {
		t.Fatalf("delayed nack was not delivered: %+v", later)
	}
}

func TestHealthDraining(t *testing.T) {
	e := newEnv(t, nil)
	var body struct {
		Status string `json:"status"`
		Ready  bool   `json:"ready"`
	}
	if status := e.do(t, http.MethodGet, "/healthz", "", nil, &body); status != http.StatusOK || !body.Ready {
		t.Fatalf("healthy status=%d ready=%v", status, body.Ready)
	}
	e.api.SetDraining()
	if status := e.do(t, http.MethodGet, "/healthz", "", nil, &body); status != http.StatusServiceUnavailable || body.Ready || body.Status != "draining" {
		t.Fatalf("draining status=%d ready=%v status=%q", status, body.Ready, body.Status)
	}
}

func TestDeadLetterOnNack(t *testing.T) {
	e := newEnv(t, nil)
	publish(t, e, "risky", "poison")

	var res consumeResponse
	e.do(t, http.MethodPost, "/v1/topics/risky/consume", "", map[string]any{
		"group": "g", "consumer": "c", "max_messages": 10, "max_wait_ms": 0,
	}, &res)
	if len(res.Messages) != 1 {
		t.Fatalf("got %d messages, want 1", len(res.Messages))
	}
	m := res.Messages[0]
	e.do(t, http.MethodPost, "/v1/topics/risky/groups/g/nack", "", map[string]any{
		"partition": m.Partition, "offsets": []int64{m.Offset}, "requeue": false,
	}, nil)

	var dlq consumeResponse
	status := e.do(t, http.MethodPost, "/v1/topics/risky.dlq/consume", "", map[string]any{
		"group": "audit", "consumer": "a1", "max_messages": 10, "max_wait_ms": 0,
	}, &dlq)
	if status != http.StatusOK {
		t.Fatalf("dlq consume status = %d", status)
	}
	if len(dlq.Messages) != 1 {
		t.Fatalf("dlq has %d messages, want 1", len(dlq.Messages))
	}
	headers := map[string]string{}
	for _, h := range dlq.Messages[0].Headers {
		headers[h.Key] = h.Value
	}
	if headers["x-original-topic"] != "risky" {
		t.Fatalf("x-original-topic = %q", headers["x-original-topic"])
	}
}

func TestAuthRoles(t *testing.T) {
	keys := []config.EnvKey{
		{Key: "adm", Role: config.RoleAdmin},
		{Key: "wrt", Role: config.RoleWrite},
		{Key: "rdr", Role: config.RoleRead},
	}
	e := newEnv(t, keys)

	if status := e.do(t, http.MethodGet, "/v1/topics", "", nil, nil); status != http.StatusUnauthorized {
		t.Fatalf("no token status = %d, want 401", status)
	}
	if status := e.do(t, http.MethodGet, "/v1/topics", "nope", nil, nil); status != http.StatusUnauthorized {
		t.Fatalf("bad token status = %d, want 401", status)
	}
	if status := e.do(t, http.MethodGet, "/v1/topics", "rdr", nil, nil); status != http.StatusOK {
		t.Fatalf("read list status = %d, want 200", status)
	}
	body := map[string]any{"name": "secured"}
	if status := e.do(t, http.MethodPost, "/v1/topics", "rdr", body, nil); status != http.StatusForbidden {
		t.Fatalf("read create status = %d, want 403", status)
	}
	if status := e.do(t, http.MethodPost, "/v1/topics", "wrt", body, nil); status != http.StatusCreated {
		t.Fatalf("write create status = %d, want 201", status)
	}
	if status := e.do(t, http.MethodPost, "/v1/topics/secured/messages", "rdr", map[string]any{
		"messages": []map[string]string{{"value": "x"}},
	}, nil); status != http.StatusForbidden {
		t.Fatalf("read publish status = %d, want 403", status)
	}
	if status := e.do(t, http.MethodGet, "/v1/keys", "wrt", nil, nil); status != http.StatusForbidden {
		t.Fatalf("write keys status = %d, want 403", status)
	}
	if status := e.do(t, http.MethodGet, "/v1/keys", "adm", nil, nil); status != http.StatusOK {
		t.Fatalf("admin keys status = %d, want 200", status)
	}
}

func TestDynamicKeys(t *testing.T) {
	e := newEnv(t, []config.EnvKey{{Key: "adm", Role: config.RoleAdmin}})
	var created struct {
		Key struct {
			ID string `json:"id"`
		} `json:"key"`
		Token string `json:"token"`
	}
	if status := e.do(t, http.MethodPost, "/v1/keys", "adm", map[string]string{"name": "ci", "role": "read"}, &created); status != http.StatusCreated {
		t.Fatalf("create key status = %d", status)
	}
	if created.Token == "" || created.Key.ID == "" {
		t.Fatal("create key returned empty token or id")
	}
	if status := e.do(t, http.MethodGet, "/v1/topics", created.Token, nil, nil); status != http.StatusOK {
		t.Fatalf("new key status = %d", status)
	}
	if status := e.do(t, http.MethodDelete, "/v1/keys/"+created.Key.ID, "adm", nil, nil); status != http.StatusNoContent {
		t.Fatalf("delete key status = %d", status)
	}
	if status := e.do(t, http.MethodGet, "/v1/topics", created.Token, nil, nil); status != http.StatusUnauthorized {
		t.Fatalf("revoked key status = %d, want 401", status)
	}
}

func TestPurgeKeepsOffsets(t *testing.T) {
	e := newEnv(t, nil)
	publish(t, e, "purge-me", "a", "b")
	e.do(t, http.MethodPost, "/v1/topics/purge-me/purge", "", nil, nil)

	var topic topicResponse
	status := e.do(t, http.MethodGet, "/v1/topics/purge-me", "", nil, &topic)
	if status != http.StatusOK {
		t.Fatalf("topic status = %d", status)
	}
	if topic.Messages != 0 {
		t.Fatalf("messages = %d after purge", topic.Messages)
	}
	for _, p := range topic.Partitions {
		if p.NextOffset == 0 && p.OldestOffset == 0 {
			// partition never received a message
			continue
		}
		if p.OldestOffset != p.NextOffset {
			t.Fatalf("partition %d oldest=%d next=%d", p.Partition, p.OldestOffset, p.NextOffset)
		}
	}
}

func TestWebSocketConsumer(t *testing.T) {
	e := newEnv(t, nil)
	wsURL := "ws" + strings.TrimPrefix(e.server.URL, "http") + "/v1/ws"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))

	var event map[string]any
	if err := conn.ReadJSON(&event); err != nil {
		t.Fatalf("read ready: %v", err)
	}
	if event["type"] != "ready" {
		t.Fatalf("first event = %v", event)
	}
	if m := e.broker.Metrics(); m.WSConnections != 1 || m.WSConnectionsTotal != 1 {
		t.Fatalf("ws gauges = %d/%d, want 1/1", m.WSConnections, m.WSConnectionsTotal)
	}
	subscribe := map[string]any{
		"type": "subscribe", "topic": "stream", "group": "g", "consumer": "ws1",
		"max_messages": 10, "wait_ms": 2000,
	}
	if err := conn.WriteJSON(subscribe); err != nil {
		t.Fatalf("write subscribe: %v", err)
	}
	if err := conn.ReadJSON(&event); err != nil {
		t.Fatalf("read subscribed: %v", err)
	}
	if event["type"] != "subscribed" {
		t.Fatalf("event = %v", event)
	}

	publish(t, e, "stream", "over-websocket")

	var messages []wireMessage
	for {
		var raw struct {
			Type     string        `json:"type"`
			Messages []wireMessage `json:"messages"`
		}
		if err := conn.ReadJSON(&raw); err != nil {
			t.Fatalf("read messages: %v", err)
		}
		if raw.Type == "error" {
			t.Fatalf("server error event: %v", raw)
		}
		if raw.Type == "messages" {
			messages = raw.Messages
			break
		}
	}
	if len(messages) != 1 || messages[0].Value != "over-websocket" {
		t.Fatalf("messages = %+v", messages)
	}
	badAck := map[string]any{
		"type": "ack", "topic": "stream", "group": "other-group",
		"partition": messages[0].Partition, "offsets": []int64{messages[0].Offset},
	}
	if err := conn.WriteJSON(badAck); err != nil {
		t.Fatalf("write mismatched ack: %v", err)
	}
	for {
		var raw struct {
			Type string `json:"type"`
			Code string `json:"code"`
		}
		if err := conn.ReadJSON(&raw); err != nil {
			t.Fatalf("read mismatched ack: %v", err)
		}
		if raw.Type == "error" {
			if raw.Code != "invalid_request" {
				t.Fatalf("mismatched ack error code = %q", raw.Code)
			}
			break
		}
		if raw.Type == "ack" {
			t.Fatal("ack for another group was accepted")
		}
	}
	ack := map[string]any{
		"type": "ack", "topic": "stream", "group": "g",
		"partition": messages[0].Partition, "offsets": []int64{messages[0].Offset},
	}
	if err := conn.WriteJSON(ack); err != nil {
		t.Fatalf("write ack: %v", err)
	}
	for {
		var raw struct {
			Type string `json:"type"`
			Code string `json:"code"`
		}
		if err := conn.ReadJSON(&raw); err != nil {
			t.Fatalf("read ack: %v", err)
		}
		if raw.Type == "error" {
			t.Fatalf("ack error: %s", raw.Code)
		}
		if raw.Type == "ack" {
			break
		}
	}
}

func TestWebSocketAuthFailuresRateLimited(t *testing.T) {
	e := newEnv(t, []config.EnvKey{{Key: "valid-key", Role: config.RoleRead}})
	wsURL := "ws" + strings.TrimPrefix(e.server.URL, "http") + "/v1/ws?token=wrong"
	for i := 0; i < 20; i++ {
		conn, resp, err := websocket.DefaultDialer.Dial(wsURL, nil)
		if err == nil {
			conn.Close()
			t.Fatalf("attempt %d unexpectedly authenticated", i+1)
		}
		if resp == nil || resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("attempt %d status = %v, want 401", i+1, resp)
		}
		resp.Body.Close()
	}
	conn, resp, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err == nil {
		conn.Close()
		t.Fatal("attempt after lockout unexpectedly authenticated")
	}
	if resp == nil || resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("locked out status = %v, want 429", resp)
	}
	resp.Body.Close()
}

func TestValidationErrors(t *testing.T) {
	e := newEnv(t, nil)
	cases := []struct {
		name string
		path string
		body any
		want int
	}{
		{"empty batch", "/v1/topics/t/messages", map[string]any{"messages": []any{}}, http.StatusBadRequest},
		{"unknown field", "/v1/topics/t/messages", map[string]any{"messages": []any{}, "nope": 1}, http.StatusBadRequest},
		{"bad topic name", "/v1/topics/__bad/messages", map[string]any{"messages": []map[string]string{{"value": "x"}}}, http.StatusBadRequest},
		{"consume without group", "/v1/topics/t/consume", map[string]any{"consumer": "c"}, http.StatusBadRequest},
		{"missing topic", "/v1/topics/does-not-exist", nil, http.StatusNotFound},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			method := http.MethodPost
			if tc.body == nil {
				method = http.MethodGet
			}
			status := e.do(t, method, tc.path, "", tc.body, nil)
			if status != tc.want {
				t.Fatalf("status = %d, want %d", status, tc.want)
			}
		})
	}
}

func TestHealthIsPublic(t *testing.T) {
	e := newEnv(t, []config.EnvKey{{Key: "adm", Role: config.RoleAdmin}})
	var health struct {
		Status string `json:"status"`
	}
	if status := e.do(t, http.MethodGet, "/healthz", "", nil, &health); status != http.StatusOK {
		t.Fatalf("health status = %d", status)
	}
	if health.Status != "ok" {
		t.Fatalf("health = %+v", health)
	}
}

func TestServerInfo(t *testing.T) {
	e := newEnv(t, nil)
	publish(t, e, "info", "x")
	var info struct {
		Version string `json:"version"`
		Topics  int    `json:"topics"`
		Auth    bool   `json:"auth_enabled"`
	}
	if status := e.do(t, http.MethodGet, "/v1/server", "", nil, &info); status != http.StatusOK {
		t.Fatalf("server status = %d", status)
	}
	if info.Version != "test" || info.Topics < 2 || info.Auth {
		t.Fatalf("server info = %+v", info)
	}
}

func TestMetricsExposition(t *testing.T) {
	e := newEnv(t, nil)
	publish(t, e, "metrics", "x")
	res, err := http.Get(e.server.URL + "/metrics")
	if err != nil {
		t.Fatalf("metrics: %v", err)
	}
	defer res.Body.Close()
	raw, _ := io.ReadAll(res.Body)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("metrics status = %d", res.StatusCode)
	}
	for _, want := range []string{
		"tinytunnel_published_total",
		"tinytunnel_stored_messages",
		"tinytunnel_http_request_duration_seconds_bucket",
		"tinytunnel_ws_connections",
		"tinytunnel_ws_slow_consumers_total",
	} {
		if !strings.Contains(string(raw), want) {
			t.Fatalf("metrics missing %s", want)
		}
	}
}

func TestNotFoundRoute(t *testing.T) {
	e := newEnv(t, nil)
	var body apiError
	status := e.do(t, http.MethodGet, "/v1/nope", "", nil, &body)
	if status != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", status)
	}
	if body.Error.Code == "" {
		t.Fatal("404 response has no error code")
	}
}

func TestTelemetryEndpoint(t *testing.T) {
	e := newEnv(t, nil)
	publish(t, e, "telemetry", "a", "b")

	var out struct {
		GeneratedAt time.Time `json:"generated_at"`
		Samples     []struct {
			Time time.Time `json:"time"`
		} `json:"samples"`
		Counters struct {
			Published uint64 `json:"published_total"`
		} `json:"counters"`
		Gauges struct {
			Topics int `json:"topics"`
		} `json:"gauges"`
		HTTP struct {
			RequestsTotal uint64  `json:"requests_total"`
			P95MS         float64 `json:"p95_ms"`
		} `json:"http"`
		Disk struct {
			Path      string `json:"path"`
			Available bool   `json:"available"`
		} `json:"disk"`
	}
	status := e.do(t, http.MethodGet, "/v1/telemetry", "", nil, &out)
	if status != http.StatusOK {
		t.Fatalf("telemetry status = %d", status)
	}
	if out.GeneratedAt.IsZero() {
		t.Fatal("generated_at is zero")
	}
	if len(out.Samples) != 1 {
		t.Fatalf("samples = %d, want 1", len(out.Samples))
	}
	if out.Counters.Published != 2 {
		t.Fatalf("published = %d, want 2", out.Counters.Published)
	}
	if out.Gauges.Topics < 1 {
		t.Fatalf("topics gauge = %d, want >= 1", out.Gauges.Topics)
	}
	if out.HTTP.RequestsTotal == 0 {
		t.Fatal("http requests_total = 0")
	}
	if out.Disk.Path == "" {
		t.Fatal("disk path is empty")
	}

	// A second read within the interval must not append a sample.
	status = e.do(t, http.MethodGet, "/v1/telemetry", "", nil, &out)
	if status != http.StatusOK {
		t.Fatalf("telemetry status = %d", status)
	}
	if len(out.Samples) != 1 {
		t.Fatalf("samples after immediate read = %d, want 1", len(out.Samples))
	}
}

func TestPublishMsgIDDeduplicates(t *testing.T) {
	e := newEnv(t, nil)
	var first struct {
		Published []struct {
			Partition int   `json:"partition"`
			Offset    int64 `json:"offset"`
			Deduped   bool  `json:"deduped"`
		} `json:"published"`
	}
	status := e.do(t, http.MethodPost, "/v1/topics/orders/messages", "", map[string]any{
		"messages": []map[string]any{{"value": "one", "msg_id": "order-1"}},
	}, &first)
	if status != http.StatusCreated || len(first.Published) != 1 || first.Published[0].Deduped {
		t.Fatalf("first publish status=%d body=%+v", status, first)
	}
	var second struct {
		Published []struct {
			Partition int   `json:"partition"`
			Offset    int64 `json:"offset"`
			Deduped   bool  `json:"deduped"`
		} `json:"published"`
	}
	status = e.do(t, http.MethodPost, "/v1/topics/orders/messages", "", map[string]any{
		"messages": []map[string]any{{"value": "one", "msg_id": "order-1"}},
	}, &second)
	if status != http.StatusCreated || len(second.Published) != 1 || !second.Published[0].Deduped {
		t.Fatalf("second publish status=%d body=%+v", status, second)
	}
	if second.Published[0].Offset != first.Published[0].Offset {
		t.Fatalf("deduped offset = %d, want %d", second.Published[0].Offset, first.Published[0].Offset)
	}

	var consumed consumeResponse
	e.do(t, http.MethodPost, "/v1/topics/orders/consume", "", map[string]any{
		"group": "g", "consumer": "c", "max_messages": 10, "max_wait_ms": 0,
	}, &consumed)
	if len(consumed.Messages) != 1 || consumed.Messages[0].MsgID != "order-1" {
		t.Fatalf("consumed = %+v", consumed.Messages)
	}
	// The id is exposed as msg_id only; the reserved header never appears as
	// an application header a client could echo back.
	if len(consumed.Messages[0].Headers) != 0 {
		t.Fatalf("consumed headers = %+v", consumed.Messages[0].Headers)
	}

	var apiErr apiError
	status = e.do(t, http.MethodPost, "/v1/topics/orders/messages", "", map[string]any{
		"messages": []map[string]any{{
			"value":   "forged",
			"headers": []map[string]string{{"key": "x-msg-id", "value": "forged"}},
		}},
	}, &apiErr)
	if status != http.StatusBadRequest || apiErr.Error.Code != "invalid_request" {
		t.Fatalf("reserved header status=%d body=%+v", status, apiErr)
	}

	var metrics struct {
		Metrics struct {
			Deduped uint64 `json:"deduped_total"`
		} `json:"metrics"`
	}
	e.do(t, http.MethodGet, "/v1/stats", "", nil, &metrics)
	if metrics.Metrics.Deduped != 1 {
		t.Fatalf("deduped_total = %d", metrics.Metrics.Deduped)
	}
}

func TestResetGroupByTimestamp(t *testing.T) {
	e := newEnv(t, nil)
	base := time.Now().UTC().Truncate(time.Millisecond)
	msgs := make([]map[string]any, 3)
	for i := range msgs {
		msgs[i] = map[string]any{
			"value":     "v",
			"partition": 0,
			"timestamp": base.Add(time.Duration(i) * time.Second),
		}
	}
	status := e.do(t, http.MethodPost, "/v1/topics/timeline/messages", "", map[string]any{"messages": msgs}, nil)
	if status != http.StatusCreated {
		t.Fatalf("publish status = %d", status)
	}
	e.do(t, http.MethodPost, "/v1/topics/timeline/consume", "", map[string]any{
		"group": "g", "consumer": "c", "max_messages": 10, "max_wait_ms": 0,
	}, nil)

	var group struct {
		Partitions []struct {
			Partition int   `json:"partition"`
			Committed int64 `json:"committed_offset"`
		} `json:"partitions"`
	}
	status = e.do(t, http.MethodPost, "/v1/topics/timeline/groups/g/reset", "", map[string]any{
		"partition": 0,
		"timestamp": base.Add(1500 * time.Millisecond),
	}, &group)
	if status != http.StatusOK || len(group.Partitions) == 0 || group.Partitions[0].Committed != 2 {
		t.Fatalf("reset status=%d body=%+v", status, group)
	}

	if status := e.do(t, http.MethodPost, "/v1/topics/timeline/groups/g/reset", "", map[string]any{
		"partition": 0,
	}, nil); status != http.StatusBadRequest {
		t.Fatalf("empty reset status = %d", status)
	}
	if status := e.do(t, http.MethodPost, "/v1/topics/timeline/groups/g/reset", "", map[string]any{
		"partition": 0, "offset": "latest", "timestamp": base,
	}, nil); status != http.StatusBadRequest {
		t.Fatalf("ambiguous reset status = %d", status)
	}
}

func TestWebSocketDrain(t *testing.T) {
	e := newEnv(t, nil)
	wsURL := "ws" + strings.TrimPrefix(e.server.URL, "http") + "/v1/ws"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))

	var event map[string]any
	if err := conn.ReadJSON(&event); err != nil || event["type"] != "ready" {
		t.Fatalf("ready event=%v err=%v", event, err)
	}
	if err := conn.WriteJSON(map[string]any{
		"type": "subscribe", "topic": "stream", "group": "g", "consumer": "ws1",
		"max_messages": 10, "wait_ms": 2000,
	}); err != nil {
		t.Fatal(err)
	}
	if err := conn.ReadJSON(&event); err != nil || event["type"] != "subscribed" {
		t.Fatalf("subscribed event=%v err=%v", event, err)
	}

	publish(t, e, "stream", "needs-ack")
	var messages []wireMessage
	for {
		var raw struct {
			Type     string        `json:"type"`
			Messages []wireMessage `json:"messages"`
		}
		if err := conn.ReadJSON(&raw); err != nil {
			t.Fatalf("read messages: %v", err)
		}
		if raw.Type == "messages" {
			messages = raw.Messages
			break
		}
	}
	if len(messages) != 1 {
		t.Fatalf("messages = %+v", messages)
	}

	e.api.SetDraining()
	var drain struct {
		Type           string `json:"type"`
		DrainTimeoutMs int64  `json:"drain_timeout_ms"`
	}
	if err := conn.ReadJSON(&drain); err != nil {
		t.Fatalf("read draining: %v", err)
	}
	if drain.Type != "draining" || drain.DrainTimeoutMs != e.cfg.DrainTimeout.Milliseconds() {
		t.Fatalf("draining event = %+v", drain)
	}
	if err := conn.WriteJSON(map[string]any{
		"type": "ack", "topic": "stream", "group": "g",
		"partition": messages[0].Partition, "offsets": []int64{messages[0].Offset},
	}); err != nil {
		t.Fatal(err)
	}
	for {
		var raw struct {
			Type string `json:"type"`
			Code string `json:"code"`
		}
		if err := conn.ReadJSON(&raw); err != nil {
			t.Fatalf("read ack after drain: %v", err)
		}
		if raw.Type == "ack" {
			break
		}
		if raw.Type == "error" {
			t.Fatalf("ack error: %s", raw.Code)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := e.api.WaitDrained(ctx); err != nil {
		t.Fatalf("wait drained: %v", err)
	}
	if _, _, err := websocket.DefaultDialer.Dial(wsURL, nil); err == nil {
		t.Fatal("dial after draining should fail")
	}
}
