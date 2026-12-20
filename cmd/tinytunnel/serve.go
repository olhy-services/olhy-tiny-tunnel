package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/olhy-services/olhy-tiny-tunnel/internal/api"
	"github.com/olhy-services/olhy-tiny-tunnel/internal/audit"
	"github.com/olhy-services/olhy-tiny-tunnel/internal/auth"
	"github.com/olhy-services/olhy-tiny-tunnel/internal/broker"
	"github.com/olhy-services/olhy-tiny-tunnel/internal/config"
)

// envKeyList collects --api-key flags without printing secret values.
type envKeyList []config.EnvKey

func (l *envKeyList) String() string {
	return fmt.Sprintf("%d key(s)", len(*l))
}

func (l *envKeyList) Set(raw string) error {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return errors.New("api key cannot be empty")
	}
	key, role, ok := strings.Cut(raw, ":")
	entry := config.EnvKey{Key: strings.TrimSpace(key), Role: config.RoleAdmin}
	if ok {
		entry.Role = config.Role(strings.TrimSpace(role))
	}
	if entry.Key == "" {
		return errors.New("api key cannot be empty")
	}
	if !entry.Role.Valid() {
		return fmt.Errorf("invalid role %q", entry.Role)
	}
	*l = append(*l, entry)
	return nil
}

func cmdServe(args []string) error {
	cfg := config.Default()
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	addr := fs.String("addr", cfg.Addr, "listen address")
	dataDir := fs.String("data-dir", cfg.DataDir, "data directory")
	logLevel := fs.String("log-level", cfg.LogLevel, "debug, info, warn or error")
	logFormat := fs.String("log-format", cfg.LogFormat, "json or text")
	tlsCert := fs.String("tls-cert", cfg.TLSCert, "TLS certificate file")
	tlsKey := fs.String("tls-key", cfg.TLSKey, "TLS key file")
	apiKeys := envKeyList(cfg.APIKeys)
	fs.Var(&apiKeys, "api-key", "API key as token[:role], repeatable (role defaults to admin)")
	autoCreate := fs.Bool("auto-create-topics", cfg.AutoCreateTopics, "create topics on first publish")
	fsync := fs.String("fsync", cfg.Fsync, "always, interval or never")
	defaultPartitions := fs.Int("default-partitions", cfg.DefaultPartitions, "partitions for new topics")
	defaultRetention := fs.Duration("default-retention", time.Duration(cfg.DefaultRetentionMs)*time.Millisecond, "default retention window")
	visibility := fs.Duration("visibility-timeout", cfg.VisibilityTimeout, "redelivery timeout for unacknowledged messages")
	maxAttempts := fs.Int("max-attempts", cfg.MaxAttempts, "delivery attempts before dead letter")
	maxAckPending := fs.Int("max-ack-pending", cfg.MaxAckPending, "in-flight messages per consumer (0 = unlimited)")
	dedupeWindow := fs.Duration("dedupe-window", cfg.DedupeWindow, "publish deduplication window by msg_id (0 = disabled)")
	drainTimeout := fs.Duration("drain-timeout", cfg.DrainTimeout, "time a WebSocket consumer has to ack after draining")
	trustedProxy := fs.Bool("trusted-proxy", cfg.TrustedProxy, "trust X-Forwarded-For from a proxy you control")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("serve does not take positional arguments")
	}

	cfg.Addr = *addr
	cfg.DataDir = *dataDir
	cfg.LogLevel = *logLevel
	cfg.LogFormat = *logFormat
	cfg.TLSCert = *tlsCert
	cfg.TLSKey = *tlsKey
	cfg.APIKeys = []config.EnvKey(apiKeys)
	cfg.AutoCreateTopics = *autoCreate
	cfg.Fsync = *fsync
	cfg.DefaultPartitions = *defaultPartitions
	cfg.DefaultRetentionMs = defaultRetention.Milliseconds()
	cfg.VisibilityTimeout = *visibility
	cfg.MaxAttempts = *maxAttempts
	cfg.MaxAckPending = *maxAckPending
	cfg.DedupeWindow = *dedupeWindow
	cfg.DrainTimeout = *drainTimeout
	cfg.TrustedProxy = *trustedProxy
	if version != "dev" && cfg.Version == "dev" {
		cfg.Version = version
	}

	if err := cfg.Validate(); err != nil {
		return err
	}
	logger, err := newLogger(cfg.LogLevel, cfg.LogFormat)
	if err != nil {
		return err
	}
	slog.SetDefault(logger)

	b, err := broker.New(cfg, logger)
	if err != nil {
		return err
	}
	defer func() {
		if err := b.Close(); err != nil {
			logger.Error("closing broker", "error", err)
		}
	}()

	keys, err := auth.New(cfg.DataDir, cfg.APIKeys)
	if err != nil {
		return err
	}
	auditLog, err := audit.Open(cfg.DataDir, 5000)
	if err != nil {
		return err
	}
	defer func() {
		if err := auditLog.Close(); err != nil {
			logger.Error("closing audit log", "error", err)
		}
	}()

	apiServer := api.New(cfg, b, keys, auditLog, logger)
	srv := &http.Server{
		Handler:           apiServer.Handler(),
		ReadTimeout:       cfg.ReadTimeout,
		ReadHeaderTimeout: cfg.ReadTimeout,
		WriteTimeout:      cfg.WriteTimeout,
		IdleTimeout:       cfg.IdleTimeout,
		MaxHeaderBytes:    cfg.MaxHeaderBytes,
	}

	ln, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		return err
	}
	scheme := "http"
	if cfg.TLSCert != "" {
		scheme = "https"
	}
	console := consoleURL(scheme, ln.Addr().String())
	logger.Info("tinytunnel listening",
		"addr", ln.Addr().String(),
		"console", console,
		"data_dir", cfg.DataDir,
		"version", cfg.Version,
		"auth", keys.Enabled(),
		"fsync", cfg.Fsync,
	)
	for _, warning := range cfg.Warnings() {
		logger.Warn(warning)
	}

	serveErr := make(chan error, 1)
	go func() {
		var err error
		if cfg.TLSCert != "" {
			err = srv.ServeTLS(ln, cfg.TLSCert, cfg.TLSKey)
		} else {
			err = srv.Serve(ln)
		}
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		serveErr <- err
	}()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var runErr error
	select {
	case <-ctx.Done():
		logger.Info("shutdown requested")
	case runErr = <-serveErr:
		if runErr != nil {
			logger.Error("http server stopped", "error", runErr)
		}
	}

	// Tell live WebSocket consumers to drain. http.Server.Shutdown neither
	// closes nor waits for hijacked connections, so they are awaited below.
	apiServer.SetDraining()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Error("graceful shutdown timed out", "error", err)
		_ = srv.Close()
		if runErr == nil {
			runErr = err
		}
	}
	// Every drained connection closes by itself once DrainTimeout elapses.
	drainCtx, cancelDrain := context.WithTimeout(context.Background(), cfg.DrainTimeout+2*time.Second)
	defer cancelDrain()
	if err := apiServer.WaitDrained(drainCtx); err != nil {
		logger.Warn("websocket drain timed out; unacknowledged messages will be redelivered", "error", err)
	}
	return runErr
}

func newLogger(level, format string) (*slog.Logger, error) {
	var lvl slog.Level
	switch strings.ToLower(strings.TrimSpace(level)) {
	case "debug":
		lvl = slog.LevelDebug
	case "", "info":
		lvl = slog.LevelInfo
	case "warn", "warning":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	default:
		return nil, fmt.Errorf("invalid log level %q", level)
	}
	opts := &slog.HandlerOptions{Level: lvl}
	var handler slog.Handler
	switch strings.ToLower(strings.TrimSpace(format)) {
	case "", "json":
		handler = slog.NewJSONHandler(os.Stderr, opts)
	case "text":
		handler = slog.NewTextHandler(os.Stderr, opts)
	default:
		return nil, fmt.Errorf("invalid log format %q", format)
	}
	return slog.New(handler), nil
}

// consoleURL turns a listen address into a URL a browser can open.
func consoleURL(scheme, addr string) string {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return scheme + "://" + addr
	}
	switch host {
	case "", "0.0.0.0", "::":
		host = "localhost"
	}
	return scheme + "://" + net.JoinHostPort(host, port)
}
