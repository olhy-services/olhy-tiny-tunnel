// Package api exposes the broker over HTTP and WebSocket.
package api

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/gorilla/websocket"

	"github.com/olhy-services/olhy-tiny-tunnel/internal/audit"
	"github.com/olhy-services/olhy-tiny-tunnel/internal/auth"
	"github.com/olhy-services/olhy-tiny-tunnel/internal/broker"
	"github.com/olhy-services/olhy-tiny-tunnel/internal/config"
	"github.com/olhy-services/olhy-tiny-tunnel/internal/telemetry"
	"github.com/olhy-services/olhy-tiny-tunnel/internal/web"
)

// Server wires the HTTP surface to the broker.
type Server struct {
	cfg      config.Config
	broker   *broker.Broker
	keys     *auth.Manager
	audit    *audit.Log
	logger   *slog.Logger
	failures *failureLimiter
	upgrader websocket.Upgrader
	sampler  *telemetry.Sampler
	start    time.Time
}

// New builds the HTTP server.
func New(cfg config.Config, b *broker.Broker, keys *auth.Manager, auditLog *audit.Log, logger *slog.Logger) *Server {
	if logger == nil {
		logger = slog.Default()
	}
	// Same-origin console always works; cross-origin clients must be listed in
	// TINYTUNNEL_CORS_ORIGINS.
	upgrader := websocket.Upgrader{
		ReadBufferSize:  16 << 10,
		WriteBufferSize: 16 << 10,
		CheckOrigin: func(r *http.Request) bool {
			origin := r.Header.Get("Origin")
			if origin == "" {
				return true // non-browser client
			}
			if r.Host == "" {
				return false
			}
			if origin == "http://"+r.Host || origin == "https://"+r.Host {
				return true
			}
			for _, o := range cfg.CORSOrigins {
				if o == origin {
					return true
				}
			}
			return false
		},
	}
	srv := &Server{
		cfg:      cfg,
		broker:   b,
		keys:     keys,
		audit:    auditLog,
		logger:   logger,
		failures: newFailureLimiter(20, time.Minute),
		upgrader: upgrader,
		start:    time.Now(),
	}
	srv.sampler = telemetry.New(telemetry.Options{
		Dir: cfg.DataDir,
		Counters: func() telemetry.Counters {
			m := b.Metrics()
			return telemetry.Counters{
				Published:      m.Published,
				PublishedBytes: m.PublishedBytes,
				Consumed:       m.Consumed,
				Acked:          m.Acked,
				Redelivered:    m.Redelivered,
				Dropped:        m.Dropped,
				DLQ:            m.DLQ,
				PublishErrors:  m.PublishErrors,
				ConsumeErrors:  m.ConsumeErrors,
				HTTPRequests:   m.HTTPRequests,
			}
		},
		Gauges: func() telemetry.Gauges {
			st := b.Stats()
			return telemetry.Gauges{
				Topics:     st.Topics,
				Partitions: st.Partitions,
				Groups:     st.Groups,
				Messages:   st.Messages,
				Bytes:      st.Bytes,
			}
		},
	})
	return srv
}

// Handler returns the complete middleware chain.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /healthz", s.health)
	mux.HandleFunc("GET /metrics", s.guard(config.RoleRead, s.prometheus))

	mux.HandleFunc("GET /v1/server", s.guard(config.RoleRead, s.serverInfo))
	mux.HandleFunc("GET /v1/stats", s.guard(config.RoleRead, s.stats))
	mux.HandleFunc("GET /v1/telemetry", s.guard(config.RoleRead, s.telemetrySnapshot))

	mux.HandleFunc("GET /v1/topics", s.guard(config.RoleRead, s.listTopics))
	mux.HandleFunc("POST /v1/topics", s.guard(config.RoleWrite, s.createTopic))
	mux.HandleFunc("GET /v1/topics/{topic}", s.guard(config.RoleRead, s.getTopic))
	mux.HandleFunc("PATCH /v1/topics/{topic}", s.guard(config.RoleAdmin, s.updateTopic))
	mux.HandleFunc("DELETE /v1/topics/{topic}", s.guard(config.RoleAdmin, s.deleteTopic))
	mux.HandleFunc("POST /v1/topics/{topic}/purge", s.guard(config.RoleAdmin, s.purgeTopic))

	mux.HandleFunc("GET /v1/topics/{topic}/messages", s.guard(config.RoleRead, s.readMessages))
	mux.HandleFunc("POST /v1/topics/{topic}/messages", s.guard(config.RoleWrite, s.publishMessages))
	mux.HandleFunc("POST /v1/topics/{topic}/consume", s.guard(config.RoleRead, s.consume))

	mux.HandleFunc("GET /v1/groups", s.guard(config.RoleRead, s.listGroups))
	mux.HandleFunc("GET /v1/topics/{topic}/groups", s.guard(config.RoleRead, s.listTopicGroups))
	mux.HandleFunc("GET /v1/topics/{topic}/groups/{group}", s.guard(config.RoleRead, s.getGroup))
	mux.HandleFunc("DELETE /v1/topics/{topic}/groups/{group}", s.guard(config.RoleAdmin, s.deleteGroup))
	mux.HandleFunc("POST /v1/topics/{topic}/groups/{group}/ack", s.guard(config.RoleRead, s.ack))
	mux.HandleFunc("POST /v1/topics/{topic}/groups/{group}/nack", s.guard(config.RoleRead, s.nack))
	mux.HandleFunc("POST /v1/topics/{topic}/groups/{group}/reset", s.guard(config.RoleAdmin, s.resetGroup))

	mux.HandleFunc("GET /v1/keys", s.guard(config.RoleAdmin, s.listKeys))
	mux.HandleFunc("POST /v1/keys", s.guard(config.RoleAdmin, s.createKey))
	mux.HandleFunc("DELETE /v1/keys/{id}", s.guard(config.RoleAdmin, s.deleteKey))

	mux.HandleFunc("GET /v1/audit", s.guard(config.RoleAdmin, s.listAudit))

	mux.HandleFunc("GET /v1/ws", s.websocket)

	// Unknown API paths must answer with the JSON error envelope instead of the
	// console fallback or Go's plain text 404.
	mux.HandleFunc("GET /v1/", func(w http.ResponseWriter, r *http.Request) {
		writeError(w, http.StatusNotFound, "not_found", "route not found")
	})

	mux.Handle("GET /", s.static())
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		writeError(w, http.StatusNotFound, "not_found", "route not found")
	})

	return securityHeaders(s.cors(s.logRequests(mux)))
}

func (s *Server) static() http.Handler {
	h, err := web.Handler()
	if err != nil {
		s.logger.Error("embedded console unavailable", "error", err)
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			writeError(w, http.StatusInternalServerError, "console_unavailable", "embedded console is not available in this build")
		})
	}
	return h
}

type healthResponse struct {
	Status        string `json:"status"`
	Version       string `json:"version"`
	UptimeSeconds int64  `json:"uptime_seconds"`
}

func (s *Server) health(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, healthResponse{
		Status:        "ok",
		Version:       s.cfg.Version,
		UptimeSeconds: int64(time.Since(s.start).Seconds()),
	})
}

func (s *Server) stats(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.broker.Stats())
}

type serverInfoResponse struct {
	Version       string                 `json:"version"`
	UptimeSeconds int64                  `json:"uptime_seconds"`
	StartedAt     time.Time              `json:"started_at"`
	DataDir       string                 `json:"data_dir"`
	AuthEnabled   bool                   `json:"auth_enabled"`
	Topics        int                    `json:"topics"`
	Partitions    int                    `json:"partitions"`
	Groups        int                    `json:"groups"`
	Messages      int64                  `json:"messages"`
	Bytes         int64                  `json:"bytes"`
	Metrics       broker.MetricsSnapshot `json:"metrics"`
	Limits        serverLimits           `json:"limits"`
}

type serverLimits struct {
	MaxMessageBytes     int    `json:"max_message_bytes"`
	MaxBatch            int    `json:"max_batch"`
	VisibilityTimeoutMs int64  `json:"visibility_timeout_ms"`
	MaxAttempts         int    `json:"max_attempts"`
	SessionTimeoutMs    int64  `json:"session_timeout_ms"`
	DefaultPartitions   int    `json:"default_partitions"`
	DefaultRetentionMs  int64  `json:"default_retention_ms"`
	AutoCreateTopics    bool   `json:"auto_create_topics"`
	Fsync               string `json:"fsync"`
}

func (s *Server) serverInfo(w http.ResponseWriter, r *http.Request) {
	st := s.broker.Stats()
	writeJSON(w, http.StatusOK, serverInfoResponse{
		Version:       s.cfg.Version,
		UptimeSeconds: int64(time.Since(s.start).Seconds()),
		StartedAt:     s.start,
		DataDir:       s.cfg.DataDir,
		AuthEnabled:   s.keys.Enabled(),
		Topics:        st.Topics,
		Partitions:    st.Partitions,
		Groups:        st.Groups,
		Messages:      st.Messages,
		Bytes:         st.Bytes,
		Metrics:       st.Metrics,
		Limits: serverLimits{
			MaxMessageBytes:     s.cfg.MaxMessageBytes,
			MaxBatch:            s.cfg.MaxBatch,
			VisibilityTimeoutMs: s.cfg.VisibilityTimeout.Milliseconds(),
			MaxAttempts:         s.cfg.MaxAttempts,
			SessionTimeoutMs:    s.cfg.SessionTimeout.Milliseconds(),
			DefaultPartitions:   s.cfg.DefaultPartitions,
			DefaultRetentionMs:  s.cfg.DefaultRetentionMs,
			AutoCreateTopics:    s.cfg.AutoCreateTopics,
			Fsync:               s.cfg.Fsync,
		},
	})
}

func (s *Server) prometheus(w http.ResponseWriter, r *http.Request) {
	m := s.broker.Metrics()
	st := s.broker.Stats()
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	var b []byte
	add := func(name, help, kind string, value uint64) {
		b = append(b, fmt.Sprintf("# HELP %s %s\n# TYPE %s %s\n%s %d\n", name, help, name, kind, name, value)...)
	}
	add("tinytunnel_published_total", "Messages accepted by the broker.", "counter", m.Published)
	add("tinytunnel_published_bytes_total", "Bytes accepted by the broker.", "counter", m.PublishedBytes)
	add("tinytunnel_consumed_total", "Messages delivered to consumers.", "counter", m.Consumed)
	add("tinytunnel_acked_total", "Messages acknowledged by consumers.", "counter", m.Acked)
	add("tinytunnel_redelivered_total", "Messages redelivered after a timeout or nack.", "counter", m.Redelivered)
	add("tinytunnel_dlq_total", "Messages moved to a dead letter topic.", "counter", m.DLQ)
	add("tinytunnel_dropped_total", "Messages dropped without a dead letter topic.", "counter", m.Dropped)
	add("tinytunnel_publish_errors_total", "Failed publish attempts.", "counter", m.PublishErrors)
	add("tinytunnel_consume_errors_total", "Failed consume attempts.", "counter", m.ConsumeErrors)
	add("tinytunnel_http_requests_total", "HTTP requests served.", "counter", m.HTTPRequests)
	add("tinytunnel_topics", "Topics currently registered.", "gauge", uint64(st.Topics))
	add("tinytunnel_partitions", "Partitions currently registered.", "gauge", uint64(st.Partitions))
	add("tinytunnel_stored_messages", "Messages currently retained.", "gauge", uint64(st.Messages))
	add("tinytunnel_stored_bytes", "Bytes currently retained.", "gauge", uint64(st.Bytes))
	add("tinytunnel_groups", "Consumer groups currently registered.", "gauge", uint64(st.Groups))
	_, _ = w.Write(b)
}

func (s *Server) listAudit(w http.ResponseWriter, r *http.Request) {
	limit := intQuery(r, "limit", 100)
	if limit < 1 || limit > 1000 {
		limit = 100
	}
	writeJSON(w, http.StatusOK, auditEntries{Entries: s.audit.List(limit)})
}

type auditEntries struct {
	Entries []audit.Entry `json:"entries"`
}

func (s *Server) record(r *http.Request, action, target, detail string) {
	p := principalFrom(r)
	if s.audit == nil {
		return
	}
	s.audit.Append(audit.Entry{
		Actor:  p.Actor,
		Role:   string(p.Role),
		Action: action,
		Target: target,
		Remote: s.clientIP(r),
		Detail: detail,
	})
}

func setJSON(v any) string {
	raw, err := json.Marshal(v)
	if err != nil {
		return ""
	}
	return string(raw)
}
