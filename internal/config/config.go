// Package config loads and validates the broker configuration from
// environment variables. Every value has a safe default so the broker can be
// started with no configuration at all.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Role is the permission level attached to an API key.
type Role string

const (
	RoleRead  Role = "read"
	RoleWrite Role = "write"
	RoleAdmin Role = "admin"
)

// Level returns the numeric permission level of a role. Higher is stronger.
func (r Role) Level() int {
	switch r {
	case RoleRead:
		return 1
	case RoleWrite:
		return 2
	case RoleAdmin:
		return 3
	default:
		return 0
	}
}

// Valid reports whether the role is one of the supported roles.
func (r Role) Valid() bool { return r.Level() > 0 }

// EnvKey is an API key declared through the environment.
type EnvKey struct {
	Key  string
	Role Role
}

// Config is the complete runtime configuration.
type Config struct {
	Version string

	Addr string

	DataDir string

	APIKeys []EnvKey

	LogLevel  string
	LogFormat string

	DefaultPartitions     int
	DefaultRetentionMs    int64
	DefaultRetentionBytes int64
	SegmentBytes          int64

	MaxMessageBytes int
	MaxBodyBytes    int64
	MaxBatch        int

	// MaxAckPending caps in-flight messages per consumer. Zero means unlimited.
	MaxAckPending int

	VisibilityTimeout time.Duration
	MaxAttempts       int
	SessionTimeout    time.Duration

	// DedupeWindow enables publish-side deduplication by msg_id. Zero
	// disables the check but still stores the id on the message.
	DedupeWindow time.Duration

	Fsync        string
	SyncInterval time.Duration

	AutoCreateTopics bool

	// DrainTimeout bounds how long a WebSocket consumer has to acknowledge
	// in-flight messages after the draining event.
	DrainTimeout time.Duration

	CORSOrigins []string

	ReadTimeout     time.Duration
	WriteTimeout    time.Duration
	IdleTimeout     time.Duration
	ShutdownTimeout time.Duration
	MaxHeaderBytes  int

	TLSCert string
	TLSKey  string

	// TrustedProxy enables reading the client address from X-Forwarded-For.
	// Only enable it when the broker is behind a reverse proxy you control.
	TrustedProxy bool
}

// Default returns the default configuration, already merged with the
// environment.
func Default() Config {
	c := Config{
		Addr:                  envString("TINYTUNNEL_ADDR", ":8080"),
		DataDir:               envString("TINYTUNNEL_DATA_DIR", "./data"),
		LogLevel:              envString("TINYTUNNEL_LOG_LEVEL", "info"),
		LogFormat:             envString("TINYTUNNEL_LOG_FORMAT", "json"),
		DefaultPartitions:     int(envInt("TINYTUNNEL_DEFAULT_PARTITIONS", 4)),
		DefaultRetentionMs:    envDurationMs("TINYTUNNEL_DEFAULT_RETENTION_MS", 7*24*time.Hour),
		DefaultRetentionBytes: envInt64("TINYTUNNEL_DEFAULT_RETENTION_BYTES", 0),
		SegmentBytes:          envSize("TINYTUNNEL_SEGMENT_BYTES", 128<<20),
		MaxMessageBytes:       int(envSize("TINYTUNNEL_MAX_MESSAGE_BYTES", 8<<20)),
		MaxBodyBytes:          envSize("TINYTUNNEL_MAX_BODY_BYTES", 32<<20),
		MaxBatch:              int(envInt("TINYTUNNEL_MAX_BATCH", 1000)),
		MaxAckPending:         int(envInt("TINYTUNNEL_MAX_ACK_PENDING", 0)),
		VisibilityTimeout:     envMillis("TINYTUNNEL_VISIBILITY_TIMEOUT_MS", 30*time.Second),
		MaxAttempts:           int(envInt("TINYTUNNEL_MAX_ATTEMPTS", 5)),
		SessionTimeout:        envMillis("TINYTUNNEL_SESSION_TIMEOUT_MS", 30*time.Second),
		DedupeWindow:          envMillis("TINYTUNNEL_DEDUPE_WINDOW_MS", 2*time.Minute),
		Fsync:                 envString("TINYTUNNEL_FSYNC", "interval"),
		SyncInterval:          envMillis("TINYTUNNEL_SYNC_INTERVAL_MS", 100*time.Millisecond),
		AutoCreateTopics:      envBool("TINYTUNNEL_AUTO_CREATE_TOPICS", true),
		CORSOrigins:           splitCSV(envString("TINYTUNNEL_CORS_ORIGINS", "")),
		ReadTimeout:           envMillis("TINYTUNNEL_READ_TIMEOUT_MS", 15*time.Second),
		WriteTimeout:          envMillis("TINYTUNNEL_WRITE_TIMEOUT_MS", 30*time.Second),
		IdleTimeout:           envMillis("TINYTUNNEL_IDLE_TIMEOUT_MS", 60*time.Second),
		ShutdownTimeout:       envMillis("TINYTUNNEL_SHUTDOWN_TIMEOUT_MS", 10*time.Second),
		MaxHeaderBytes:        int(envSize("TINYTUNNEL_MAX_HEADER_BYTES", 1<<20)),
		DrainTimeout:          envMillis("TINYTUNNEL_DRAIN_TIMEOUT_MS", 5*time.Second),
		TLSCert:               envString("TINYTUNNEL_TLS_CERT", ""),
		TLSKey:                envString("TINYTUNNEL_TLS_KEY", ""),
		TrustedProxy:          envBool("TINYTUNNEL_TRUSTED_PROXY", false),
	}
	c.APIKeys = parseEnvKeys(envString("TINYTUNNEL_API_KEYS", ""))
	c.Version = envString("TINYTUNNEL_VERSION", "dev")
	return c
}

// Validate rejects configurations that would produce an unsafe or broken
// broker.
func (c Config) Validate() error {
	if c.Addr == "" {
		return fmt.Errorf("config: addr is required")
	}
	if c.DataDir == "" {
		return fmt.Errorf("config: data dir is required")
	}
	if c.DefaultPartitions < 1 || c.DefaultPartitions > 1024 {
		return fmt.Errorf("config: default partitions must be between 1 and 1024")
	}
	if c.SegmentBytes < 1<<20 {
		return fmt.Errorf("config: segment bytes must be at least 1 MiB")
	}
	if c.MaxMessageBytes < 1 || int64(c.MaxMessageBytes) > c.SegmentBytes {
		return fmt.Errorf("config: max message bytes must be between 1 and segment bytes")
	}
	if c.MaxBodyBytes < int64(c.MaxMessageBytes) {
		return fmt.Errorf("config: max body bytes must be >= max message bytes")
	}
	if c.MaxBatch < 1 {
		return fmt.Errorf("config: max batch must be at least 1")
	}
	if c.MaxAckPending < 0 {
		return fmt.Errorf("config: max ack pending cannot be negative")
	}
	if c.VisibilityTimeout <= 0 {
		return fmt.Errorf("config: visibility timeout must be positive")
	}
	if c.MaxAttempts < 1 {
		return fmt.Errorf("config: max attempts must be at least 1")
	}
	if c.SessionTimeout <= 0 {
		return fmt.Errorf("config: session timeout must be positive")
	}
	if c.DedupeWindow < 0 {
		return fmt.Errorf("config: dedupe window cannot be negative")
	}
	if c.DrainTimeout < 0 {
		return fmt.Errorf("config: drain timeout cannot be negative")
	}
	switch c.Fsync {
	case "always", "interval", "never":
	default:
		return fmt.Errorf("config: fsync must be always, interval or never")
	}
	if c.SyncInterval <= 0 {
		return fmt.Errorf("config: sync interval must be positive")
	}
	if c.ReadTimeout < 0 || c.WriteTimeout < 0 || c.IdleTimeout < 0 {
		return fmt.Errorf("config: http timeouts cannot be negative")
	}
	if c.MaxHeaderBytes < 1024 {
		return fmt.Errorf("config: max header bytes must be at least 1024")
	}
	if (c.TLSCert == "") != (c.TLSKey == "") {
		return fmt.Errorf("config: tls cert and key must be provided together")
	}
	for _, k := range c.APIKeys {
		if k.Key == "" {
			return fmt.Errorf("config: api keys cannot be empty")
		}
		if !k.Role.Valid() {
			return fmt.Errorf("config: invalid role %q", k.Role)
		}
	}
	return nil
}

// Warnings returns non-fatal configuration problems worth logging.
func (c Config) Warnings() []string {
	var out []string
	if len(c.APIKeys) == 0 {
		out = append(out, "authentication is disabled: set TINYTUNNEL_API_KEYS to protect the broker")
	}
	if c.AutoCreateTopics {
		out = append(out, "auto topic creation is enabled: any client with write access can create topics")
	}
	if c.Fsync == "never" {
		out = append(out, "fsync is disabled: acknowledged writes may be lost on power failure")
	}
	return out
}

func parseEnvKeys(raw string) []EnvKey {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	var out []EnvKey
	for _, item := range strings.Split(raw, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		key, role, ok := strings.Cut(item, ":")
		if !ok {
			out = append(out, EnvKey{Key: item, Role: RoleAdmin})
			continue
		}
		out = append(out, EnvKey{Key: strings.TrimSpace(key), Role: Role(strings.TrimSpace(role))})
	}
	return out
}

func splitCSV(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	var out []string
	for _, s := range strings.Split(raw, ",") {
		if s = strings.TrimSpace(s); s != "" {
			out = append(out, s)
		}
	}
	return out
}

func envString(key, def string) string {
	if v, ok := os.LookupEnv(key); ok {
		return v
	}
	return def
}

func envInt(key string, def int64) int64 {
	raw, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(raw) == "" {
		return def
	}
	v, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
	if err != nil {
		return def
	}
	return v
}

func envInt64(key string, def int64) int64 { return envInt(key, def) }

func envBool(key string, def bool) bool {
	raw, ok := os.LookupEnv(key)
	if !ok {
		return def
	}
	v, err := strconv.ParseBool(strings.TrimSpace(raw))
	if err != nil {
		return def
	}
	return v
}

// envSize accepts plain bytes or a human suffix such as 64MiB, 512MB, 2G.
func envSize(key string, def int64) int64 {
	raw, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(raw) == "" {
		return def
	}
	v, err := ParseSize(raw)
	if err != nil {
		return def
	}
	return v
}

// ParseSize parses a byte size using binary suffixes (KiB, MiB, GiB, TiB) or
// decimal suffixes (KB, MB, GB, TB). A bare number means bytes.
func ParseSize(raw string) (int64, error) {
	s := strings.TrimSpace(strings.ToUpper(raw))
	if s == "" {
		return 0, fmt.Errorf("empty size")
	}
	mult := int64(1)
	suffixes := []struct {
		suffix string
		mult   int64
	}{
		{"KIB", 1 << 10}, {"MIB", 1 << 20}, {"GIB", 1 << 30}, {"TIB", 1 << 40},
		{"KB", 1 << 10}, {"MB", 1 << 20}, {"GB", 1 << 30}, {"TB", 1 << 40},
		{"K", 1 << 10}, {"M", 1 << 20}, {"G", 1 << 30}, {"T", 1 << 40},
		{"B", 1},
	}
	for _, sfx := range suffixes {
		if strings.HasSuffix(s, sfx.suffix) {
			mult = sfx.mult
			s = strings.TrimSpace(strings.TrimSuffix(s, sfx.suffix))
			break
		}
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || f < 0 {
		return 0, fmt.Errorf("invalid size %q", raw)
	}
	return int64(f * float64(mult)), nil
}

func envMillis(key string, def time.Duration) time.Duration {
	raw, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(raw) == "" {
		return def
	}
	v, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
	if err != nil || v < 0 {
		return def
	}
	return time.Duration(v) * time.Millisecond
}

func envDurationMs(key string, def time.Duration) int64 {
	return int64(envMillis(key, def) / time.Millisecond)
}
