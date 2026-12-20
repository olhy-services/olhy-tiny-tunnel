// Package client is the official Go SDK for Olhy Tiny Tunnel.
//
// The client speaks the broker HTTP API and, for streaming consumers, the
// WebSocket consumer protocol. Every exported method takes a context and
// returns a *Error for API failures, so callers can distinguish a missing
// topic from a network problem without parsing strings.
package client

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
	"unicode/utf8"
)

// DefaultTimeout bounds a single HTTP request when Options.HTTPClient is nil.
const DefaultTimeout = 30 * time.Second

// Options configures a Client.
type Options struct {
	// Address is the broker base URL, for example https://broker.example.com.
	// A missing scheme defaults to http.
	Address string
	// Token is sent as a bearer token on every request. Optional when the
	// broker runs without authentication.
	Token string
	// HTTPClient is used as-is. When nil a client with DefaultTimeout and a
	// connection pool sized for concurrent publishers is used.
	HTTPClient *http.Client
	// UserAgent identifies the client in access logs.
	UserAgent string
}

// Client talks to one broker.
type Client struct {
	base      *url.URL
	token     string
	http      *http.Client
	userAgent string
}

// New validates the options and returns a client.
func New(opts Options) (*Client, error) {
	addr := strings.TrimSpace(opts.Address)
	if addr == "" {
		return nil, errors.New("client: address is required")
	}
	if !strings.Contains(addr, "://") {
		addr = "http://" + addr
	}
	base, err := url.Parse(addr)
	if err != nil {
		return nil, fmt.Errorf("client: invalid address: %w", err)
	}
	if base.Host == "" {
		return nil, fmt.Errorf("client: address %q has no host", opts.Address)
	}
	base.Path = strings.TrimRight(base.Path, "/")
	hc := opts.HTTPClient
	if hc == nil {
		hc = NewHTTPClient(DefaultTimeout)
	}
	ua := opts.UserAgent
	if ua == "" {
		ua = "tinytunnel-go/0.1"
	}
	return &Client{base: base, token: opts.Token, http: hc, userAgent: ua}, nil
}

// DefaultMaxIdleConnsPerHost is how many idle connections the default client
// keeps per broker. net/http keeps only 2, so with more concurrent callers
// every extra request opened and closed its own TCP connection: publishing
// from 16 goroutines was slower than from one and left thousands of sockets in
// TIME_WAIT.
const DefaultMaxIdleConnsPerHost = 64

// NewHTTPClient returns an http.Client with the given timeout and a connection
// pool sized for concurrent publishers. Pass it in Options.HTTPClient when you
// need a different timeout but want to keep the pooling.
func NewHTTPClient(timeout time.Duration) *http.Client {
	transport := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          4 * DefaultMaxIdleConnsPerHost,
		MaxIdleConnsPerHost:   DefaultMaxIdleConnsPerHost,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: time.Second,
	}
	return &http.Client{Timeout: timeout, Transport: transport}
}

// NewFromEnv builds a client from TINYTUNNEL_URL and TINYTUNNEL_TOKEN.
func NewFromEnv() (*Client, error) {
	addr := os.Getenv("TINYTUNNEL_URL")
	if addr == "" {
		addr = "http://127.0.0.1:8080"
	}
	return New(Options{Address: addr, Token: os.Getenv("TINYTUNNEL_TOKEN")})
}

// Address returns the normalized base URL without credentials.
func (c *Client) Address() string { return c.base.String() }

// Error is a non-2xx API response.
type Error struct {
	Status  int    `json:"-"`
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (e *Error) Error() string {
	if e.Code == "" {
		return fmt.Sprintf("tinytunnel: http %d: %s", e.Status, e.Message)
	}
	return fmt.Sprintf("tinytunnel: %s: %s", e.Code, e.Message)
}

// IsCode reports whether err is an API error with the given code.
func IsCode(err error, code string) bool {
	var apiErr *Error
	return errors.As(err, &apiErr) && apiErr.Code == code
}

// IsNotFound reports whether the broker answered 404.
func IsNotFound(err error) bool {
	var apiErr *Error
	return errors.As(err, &apiErr) && apiErr.Status == http.StatusNotFound
}

// Header is a message header.
type Header struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

// Message is one message as returned by Read, Consume or Subscribe.
type Message struct {
	Topic     string
	Partition int
	Offset    int64
	Timestamp time.Time
	MsgID     string
	Key       []byte
	Value     []byte
	Headers   []Header
	Attempts  int
}

// PublishMessage is one message to append. Nil Key and Value are stored as
// absent; empty non-nil slices are stored as empty. MsgID deduplicates
// publishes inside the broker window.
type PublishMessage struct {
	Key       []byte
	Value     []byte
	Headers   []Header
	Partition *int
	Timestamp time.Time
	MsgID     string
}

// PublishResult identifies where a message was stored. Deduped is true when the
// broker returned an already stored message for the same MsgID.
type PublishResult struct {
	Partition int   `json:"partition"`
	Offset    int64 `json:"offset"`
	Deduped   bool  `json:"deduped,omitempty"`
}

// TopicMeta is the persisted topic configuration.
type TopicMeta struct {
	Name           string    `json:"name"`
	Partitions     int       `json:"partitions"`
	RetentionMs    int64     `json:"retention_ms"`
	RetentionBytes int64     `json:"retention_bytes"`
	SegmentBytes   int64     `json:"segment_bytes"`
	CreatedAt      time.Time `json:"created_at"`
}

// PartitionStats is a snapshot of one partition log.
type PartitionStats struct {
	Partition    int   `json:"partition"`
	OldestOffset int64 `json:"oldest_offset"`
	NextOffset   int64 `json:"next_offset"`
	Messages     int64 `json:"messages"`
	Bytes        int64 `json:"bytes"`
	Segments     int   `json:"segments"`
}

// Topic is a topic snapshot.
type Topic struct {
	Meta       TopicMeta        `json:"meta"`
	Messages   int64            `json:"messages"`
	Bytes      int64            `json:"bytes"`
	Partitions []PartitionStats `json:"partitions"`
	Groups     int              `json:"groups"`
	DLQ        string           `json:"dlq,omitempty"`
}

// CreateTopicOptions configures topic creation. Zero values inherit broker
// defaults.
type CreateTopicOptions struct {
	Name           string
	Partitions     int
	RetentionMs    *int64
	RetentionBytes *int64
	SegmentBytes   *int64
}

// GroupMember is a live consumer session.
type GroupMember struct {
	ID       string    `json:"id"`
	LastSeen time.Time `json:"last_seen"`
}

// PartitionAssignment describes a group's progress on one partition.
type PartitionAssignment struct {
	Partition int    `json:"partition"`
	Consumer  string `json:"consumer,omitempty"`
	Committed int64  `json:"committed_offset"`
	Delivered int64  `json:"delivered_offset"`
	Next      int64  `json:"next_offset"`
	Inflight  int    `json:"inflight"`
	Lag       int64  `json:"lag"`
}

// Group is a consumer group snapshot.
type Group struct {
	Name         string                `json:"name"`
	Topic        string                `json:"topic"`
	Members      []GroupMember         `json:"members"`
	Partitions   []PartitionAssignment `json:"partitions"`
	TotalLag     int64                 `json:"total_lag"`
	Inflight     int                   `json:"inflight"`
	Redeliveries int                   `json:"pending_redeliveries"`
}

// ConsumeRequest asks for a batch from a consumer group.
type ConsumeRequest struct {
	Topic       string
	Group       string
	Consumer    string
	MaxMessages int
	// MaxWait is capped by the server at 30s.
	MaxWait time.Duration
	// Partition restricts consumption to one partition. Nil lets the group
	// assign partitions across its consumers.
	Partition *int
}

// ConsumeResult is one consume response.
type ConsumeResult struct {
	Messages   []Message
	Partitions []int
	Lag        int64
}

// APIKey is a key without its secret.
type APIKey struct {
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	Role      string    `json:"role"`
	Prefix    string    `json:"prefix"`
	CreatedAt time.Time `json:"created_at"`
	Source    string    `json:"source"`
}

// CreatedKey is the one-time result of creating a key.
type CreatedKey struct {
	Key   APIKey `json:"key"`
	Token string `json:"token"`
}

// AuditEntry is one administrative action.
type AuditEntry struct {
	Time   time.Time `json:"time"`
	Actor  string    `json:"actor"`
	Role   string    `json:"role"`
	Action string    `json:"action"`
	Target string    `json:"target,omitempty"`
	Remote string    `json:"remote,omitempty"`
	Detail string    `json:"detail,omitempty"`
}

// ServerInfo is the broker configuration and counters.
type ServerInfo struct {
	Version       string    `json:"version"`
	UptimeSeconds int64     `json:"uptime_seconds"`
	StartedAt     time.Time `json:"started_at"`
	DataDir       string    `json:"data_dir"`
	AuthEnabled   bool      `json:"auth_enabled"`
	Topics        int       `json:"topics"`
	Partitions    int       `json:"partitions"`
	Groups        int       `json:"groups"`
	Messages      int64     `json:"messages"`
	Bytes         int64     `json:"bytes"`
	Metrics       Metrics   `json:"metrics"`
}

// Metrics is the broker counter snapshot.
type Metrics struct {
	Published      uint64 `json:"published_total"`
	PublishedBytes uint64 `json:"published_bytes_total"`
	Deduped        uint64 `json:"deduped_total"`
	Consumed       uint64 `json:"consumed_total"`
	Acked          uint64 `json:"acked_total"`
	Redelivered    uint64 `json:"redelivered_total"`
	Dropped        uint64 `json:"dropped_total"`
	DLQ            uint64 `json:"dlq_total"`
	PublishErrors  uint64 `json:"publish_errors_total"`
	ConsumeErrors  uint64 `json:"consume_errors_total"`
	HTTPRequests   uint64 `json:"http_requests_total"`
}

// Health is the unauthenticated liveness response.
type Health struct {
	Status        string `json:"status"`
	Version       string `json:"version"`
	UptimeSeconds int64  `json:"uptime_seconds"`
}

// Health checks liveness. It needs no token.
func (c *Client) Health(ctx context.Context) (Health, error) {
	var out Health
	err := c.do(ctx, http.MethodGet, "/healthz", nil, nil, &out)
	return out, err
}

// ServerInfo returns the broker configuration and counters.
func (c *Client) ServerInfo(ctx context.Context) (ServerInfo, error) {
	var out ServerInfo
	err := c.do(ctx, http.MethodGet, "/v1/server", nil, nil, &out)
	return out, err
}

// Metrics returns the Prometheus exposition text.
func (c *Client) Metrics(ctx context.Context) (string, error) {
	req, err := c.request(ctx, http.MethodGet, "/metrics", nil, nil)
	if err != nil {
		return "", err
	}
	res, err := c.http.Do(req)
	if err != nil {
		return "", fmt.Errorf("tinytunnel: %w", err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	if err != nil {
		return "", fmt.Errorf("tinytunnel: %w", err)
	}
	if res.StatusCode < 200 || res.StatusCode > 299 {
		return "", decodeError(res.StatusCode, body)
	}
	return string(body), nil
}

// Topics lists every topic, including dead letter topics.
func (c *Client) Topics(ctx context.Context) ([]Topic, error) {
	var out struct {
		Topics []Topic `json:"topics"`
	}
	err := c.do(ctx, http.MethodGet, "/v1/topics", nil, nil, &out)
	return out.Topics, err
}

// Topic returns one topic snapshot.
func (c *Client) Topic(ctx context.Context, name string) (Topic, error) {
	var out Topic
	err := c.do(ctx, http.MethodGet, "/v1/topics/"+url.PathEscape(name), nil, nil, &out)
	return out, err
}

// CreateTopic creates a topic and its dead letter topic.
func (c *Client) CreateTopic(ctx context.Context, opts CreateTopicOptions) (Topic, error) {
	body := struct {
		Name           string `json:"name"`
		Partitions     int    `json:"partitions,omitempty"`
		RetentionMs    *int64 `json:"retention_ms,omitempty"`
		RetentionBytes *int64 `json:"retention_bytes,omitempty"`
		SegmentBytes   *int64 `json:"segment_bytes,omitempty"`
	}{
		Name:           opts.Name,
		Partitions:     opts.Partitions,
		RetentionMs:    opts.RetentionMs,
		RetentionBytes: opts.RetentionBytes,
		SegmentBytes:   opts.SegmentBytes,
	}
	var out Topic
	err := c.do(ctx, http.MethodPost, "/v1/topics", nil, body, &out)
	return out, err
}

// DeleteTopic removes a topic, its groups and its dead letter topic.
func (c *Client) DeleteTopic(ctx context.Context, name string) error {
	return c.do(ctx, http.MethodDelete, "/v1/topics/"+url.PathEscape(name), nil, nil, nil)
}

// PurgeTopic removes every message but keeps offsets continuous.
func (c *Client) PurgeTopic(ctx context.Context, name string) error {
	return c.do(ctx, http.MethodPost, "/v1/topics/"+url.PathEscape(name)+"/purge", nil, nil, nil)
}

// UpdateTopicRetention changes the retention policy at runtime.
func (c *Client) UpdateTopicRetention(ctx context.Context, name string, retentionMs, retentionBytes *int64) (Topic, error) {
	body := struct {
		RetentionMs    *int64 `json:"retention_ms,omitempty"`
		RetentionBytes *int64 `json:"retention_bytes,omitempty"`
	}{RetentionMs: retentionMs, RetentionBytes: retentionBytes}
	var out Topic
	err := c.do(ctx, http.MethodPatch, "/v1/topics/"+url.PathEscape(name), nil, body, &out)
	return out, err
}

// Publish appends messages to a topic. The topic is created automatically when
// the broker allows it.
func (c *Client) Publish(ctx context.Context, topic string, msgs ...PublishMessage) ([]PublishResult, error) {
	if len(msgs) == 0 {
		return nil, errors.New("client: publish needs at least one message")
	}
	wire := make([]wirePublishMessage, len(msgs))
	for i, m := range msgs {
		w, err := toWireMessage(m)
		if err != nil {
			return nil, err
		}
		wire[i] = w
	}
	var out struct {
		Published []PublishResult `json:"published"`
	}
	err := c.do(ctx, http.MethodPost, "/v1/topics/"+url.PathEscape(topic)+"/messages", nil,
		struct {
			Messages []wirePublishMessage `json:"messages"`
		}{Messages: wire}, &out)
	return out.Published, err
}

// Read returns raw messages from one partition. offset may be "earliest",
// "latest" or a decimal offset. nextOffset is where a following Read starts.
func (c *Client) Read(ctx context.Context, topic string, partition int, offset string, limit int) (msgs []Message, nextOffset int64, err error) {
	if limit <= 0 {
		limit = 50
	}
	q := url.Values{}
	q.Set("partition", fmt.Sprintf("%d", partition))
	if offset != "" {
		q.Set("offset", offset)
	}
	q.Set("limit", fmt.Sprintf("%d", limit))
	var out struct {
		Messages   []wireMessage `json:"messages"`
		NextOffset int64         `json:"next_offset"`
	}
	if err := c.do(ctx, http.MethodGet, "/v1/topics/"+url.PathEscape(topic)+"/messages", q, nil, &out); err != nil {
		return nil, 0, err
	}
	msgs = make([]Message, len(out.Messages))
	for i, m := range out.Messages {
		msgs[i] = m.toMessage()
	}
	return msgs, out.NextOffset, nil
}

// Consume fetches one batch for a group, waiting up to MaxWait for new
// messages. Delivered messages stay in flight until Ack or Nack.
func (c *Client) Consume(ctx context.Context, req ConsumeRequest) (ConsumeResult, error) {
	if req.Group == "" || req.Consumer == "" {
		return ConsumeResult{}, errors.New("client: consume needs group and consumer")
	}
	body := struct {
		Group       string `json:"group"`
		Consumer    string `json:"consumer"`
		MaxMessages int    `json:"max_messages,omitempty"`
		MaxWaitMs   int64  `json:"max_wait_ms,omitempty"`
		Partition   *int   `json:"partition,omitempty"`
	}{
		Group:       req.Group,
		Consumer:    req.Consumer,
		MaxMessages: req.MaxMessages,
		MaxWaitMs:   req.MaxWait.Milliseconds(),
		Partition:   req.Partition,
	}
	var out struct {
		Messages   []wireMessage `json:"messages"`
		Partitions []int         `json:"partitions"`
		Lag        int64         `json:"lag"`
	}
	if err := c.do(ctx, http.MethodPost, "/v1/topics/"+url.PathEscape(req.Topic)+"/consume", nil, body, &out); err != nil {
		return ConsumeResult{}, err
	}
	res := ConsumeResult{Partitions: out.Partitions, Lag: out.Lag, Messages: make([]Message, len(out.Messages))}
	for i, m := range out.Messages {
		res.Messages[i] = m.toMessage()
	}
	return res, nil
}

// Ack commits offsets for one partition. The broker commits the highest
// contiguous offset.
func (c *Client) Ack(ctx context.Context, topic, group string, partition int, offsets ...int64) (int64, error) {
	return c.ackOrNack(ctx, "ack", topic, group, partition, false, 0, offsets)
}

// Nack rejects offsets. With requeue the messages are delivered again.
func (c *Client) Nack(ctx context.Context, topic, group string, partition int, requeue bool, offsets ...int64) (int64, error) {
	return c.ackOrNack(ctx, "nack", topic, group, partition, requeue, 0, offsets)
}

// NackWithDelay rejects offsets and postpones the redelivery by delay. It is
// the HTTP equivalent of NATS' NakWithDelay.
func (c *Client) NackWithDelay(ctx context.Context, topic, group string, partition int, delay time.Duration, requeue bool, offsets ...int64) (int64, error) {
	return c.ackOrNack(ctx, "nack", topic, group, partition, requeue, delay, offsets)
}

// Extend renews the visibility timeout of in-flight offsets. It is the
// equivalent of an in-progress acknowledgement for work that can take longer
// than the visibility timeout. The committed offset does not change.
func (c *Client) Extend(ctx context.Context, topic, group string, partition int, offsets ...int64) (int64, error) {
	return c.ackOrNack(ctx, "extend", topic, group, partition, false, 0, offsets)
}

func (c *Client) ackOrNack(ctx context.Context, action, topic, group string, partition int, requeue bool, delay time.Duration, offsets []int64) (int64, error) {
	if len(offsets) == 0 {
		return 0, errors.New("client: offsets cannot be empty")
	}
	body := struct {
		Partition int     `json:"partition"`
		Offsets   []int64 `json:"offsets"`
		Requeue   bool    `json:"requeue,omitempty"`
		DelayMs   int64   `json:"delay_ms,omitempty"`
	}{Partition: partition, Offsets: offsets, Requeue: requeue, DelayMs: delay.Milliseconds()}
	var out struct {
		Committed int64 `json:"committed_offset"`
	}
	path := "/v1/topics/" + url.PathEscape(topic) + "/groups/" + url.PathEscape(group) + "/" + action
	if err := c.do(ctx, http.MethodPost, path, nil, body, &out); err != nil {
		return 0, err
	}
	return out.Committed, nil
}

// Groups lists groups, optionally filtered by topic.
func (c *Client) Groups(ctx context.Context, topic string) ([]Group, error) {
	path := "/v1/groups"
	if topic != "" {
		path = "/v1/topics/" + url.PathEscape(topic) + "/groups"
	}
	var out struct {
		Groups []Group `json:"groups"`
	}
	err := c.do(ctx, http.MethodGet, path, nil, nil, &out)
	return out.Groups, err
}

// Group returns one group snapshot.
func (c *Client) Group(ctx context.Context, topic, group string) (Group, error) {
	var out Group
	path := "/v1/topics/" + url.PathEscape(topic) + "/groups/" + url.PathEscape(group)
	err := c.do(ctx, http.MethodGet, path, nil, nil, &out)
	return out, err
}

// ResetOptions selects the new committed offset of a group reset. Set exactly
// one of Offset or Timestamp. Partition nil means every partition.
type ResetOptions struct {
	Partition *int
	Offset    string
	Timestamp *time.Time
}

// ResetGroup moves committed offsets. Offset accepts "earliest", "latest" or a
// decimal offset; Timestamp targets the first record at or after the instant.
func (c *Client) ResetGroup(ctx context.Context, topic, group string, opts ResetOptions) error {
	if opts.Timestamp == nil && opts.Offset == "" {
		return errors.New("client: reset needs offset or timestamp")
	}
	if opts.Timestamp != nil && opts.Offset != "" {
		return errors.New("client: reset takes offset or timestamp, not both")
	}
	body := struct {
		Partition *int       `json:"partition,omitempty"`
		Offset    string     `json:"offset,omitempty"`
		Timestamp *time.Time `json:"timestamp,omitempty"`
	}{Partition: opts.Partition, Offset: opts.Offset, Timestamp: opts.Timestamp}
	path := "/v1/topics/" + url.PathEscape(topic) + "/groups/" + url.PathEscape(group) + "/reset"
	return c.do(ctx, http.MethodPost, path, nil, body, nil)
}

// DeleteGroup removes a group and its offsets.
func (c *Client) DeleteGroup(ctx context.Context, topic, group string) error {
	path := "/v1/topics/" + url.PathEscape(topic) + "/groups/" + url.PathEscape(group)
	return c.do(ctx, http.MethodDelete, path, nil, nil, nil)
}

// Keys lists environment and dynamic API keys. The admin role is required.
func (c *Client) Keys(ctx context.Context) ([]APIKey, error) {
	var out struct {
		Keys []APIKey `json:"keys"`
	}
	err := c.do(ctx, http.MethodGet, "/v1/keys", nil, nil, &out)
	return out.Keys, err
}

// CreateKey creates an API key. The plaintext token is returned only once.
func (c *Client) CreateKey(ctx context.Context, name, role string) (CreatedKey, error) {
	body := struct {
		Name string `json:"name"`
		Role string `json:"role"`
	}{Name: name, Role: role}
	var out CreatedKey
	err := c.do(ctx, http.MethodPost, "/v1/keys", nil, body, &out)
	return out, err
}

// DeleteKey revokes a dynamic API key.
func (c *Client) DeleteKey(ctx context.Context, id string) error {
	return c.do(ctx, http.MethodDelete, "/v1/keys/"+url.PathEscape(id), nil, nil, nil)
}

// Audit returns administrative actions, newest first.
func (c *Client) Audit(ctx context.Context, limit int) ([]AuditEntry, error) {
	q := url.Values{}
	if limit > 0 {
		q.Set("limit", fmt.Sprintf("%d", limit))
	}
	var out struct {
		Entries []AuditEntry `json:"entries"`
	}
	err := c.do(ctx, http.MethodGet, "/v1/audit", q, nil, &out)
	return out.Entries, err
}

/* ---------- wire helpers ---------- */

type wireMessage struct {
	Topic       string    `json:"topic"`
	Partition   int       `json:"partition"`
	Offset      int64     `json:"offset"`
	Timestamp   time.Time `json:"timestamp"`
	MsgID       string    `json:"msg_id"`
	Key         string    `json:"key"`
	KeyBase64   string    `json:"key_base64"`
	Value       string    `json:"value"`
	ValueBase64 string    `json:"value_base64"`
	Headers     []Header  `json:"headers"`
	Attempts    int       `json:"attempts"`
}

func (w wireMessage) toMessage() Message {
	return Message{
		Topic:     w.Topic,
		Partition: w.Partition,
		Offset:    w.Offset,
		Timestamp: w.Timestamp,
		MsgID:     w.MsgID,
		Key:       decodeBinary(w.Key, w.KeyBase64),
		Value:     decodeBinary(w.Value, w.ValueBase64),
		Headers:   w.Headers,
		Attempts:  w.Attempts,
	}
}

type wirePublishMessage struct {
	Partition   *int      `json:"partition,omitempty"`
	MsgID       *string   `json:"msg_id,omitempty"`
	Key         *string   `json:"key,omitempty"`
	KeyBase64   *string   `json:"key_base64,omitempty"`
	Value       *string   `json:"value,omitempty"`
	ValueBase64 *string   `json:"value_base64,omitempty"`
	Headers     []Header  `json:"headers,omitempty"`
	Timestamp   time.Time `json:"timestamp,omitempty"`
}

func toWireMessage(m PublishMessage) (wirePublishMessage, error) {
	if m.Partition != nil && *m.Partition < 0 {
		return wirePublishMessage{}, errors.New("client: partition cannot be negative")
	}
	keyText, keyB64 := encodeBinary(m.Key)
	valText, valB64 := encodeBinary(m.Value)
	var msgID *string
	if m.MsgID != "" {
		id := m.MsgID
		msgID = &id
	}
	return wirePublishMessage{
		Partition:   m.Partition,
		MsgID:       msgID,
		Key:         keyText,
		KeyBase64:   keyB64,
		Value:       valText,
		ValueBase64: valB64,
		Headers:     m.Headers,
		Timestamp:   m.Timestamp,
	}, nil
}

// encodeBinary prefers UTF-8 text and falls back to base64, matching the
// server's rule. A nil slice stays absent.
func encodeBinary(b []byte) (*string, *string) {
	if b == nil {
		return nil, nil
	}
	if utf8.Valid(b) {
		s := string(b)
		return &s, nil
	}
	s := base64.StdEncoding.EncodeToString(b)
	return nil, &s
}

func decodeBinary(text, encoded string) []byte {
	if encoded != "" {
		raw, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil {
			return nil
		}
		return raw
	}
	if text == "" {
		return nil
	}
	return []byte(text)
}

/* ---------- HTTP core ---------- */

func (c *Client) request(ctx context.Context, method, path string, query url.Values, body any) (*http.Request, error) {
	u := *c.base
	u.Path = c.base.Path + path
	if query != nil {
		u.RawQuery = query.Encode()
	}
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return nil, fmt.Errorf("client: encode request: %w", err)
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, u.String(), reader)
	if err != nil {
		return nil, fmt.Errorf("client: build request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", c.userAgent)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	return req, nil
}

func (c *Client) do(ctx context.Context, method, path string, query url.Values, body, out any) error {
	req, err := c.request(ctx, method, path, query, body)
	if err != nil {
		return err
	}
	res, err := c.http.Do(req)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return fmt.Errorf("tinytunnel: %w", err)
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(res.Body, 64<<20))
	if err != nil {
		return fmt.Errorf("tinytunnel: read response: %w", err)
	}
	if res.StatusCode < 200 || res.StatusCode > 299 {
		return decodeError(res.StatusCode, raw)
	}
	if out == nil || len(bytes.TrimSpace(raw)) == 0 {
		return nil
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("tinytunnel: decode response: %w", err)
	}
	return nil
}

func decodeError(status int, raw []byte) error {
	var envelope struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(raw, &envelope); err == nil && envelope.Error.Message != "" {
		return &Error{Status: status, Code: envelope.Error.Code, Message: envelope.Error.Message}
	}
	msg := strings.TrimSpace(string(raw))
	if len(msg) > 200 {
		msg = msg[:200]
	}
	if msg == "" {
		msg = http.StatusText(status)
	}
	return &Error{Status: status, Message: msg}
}
