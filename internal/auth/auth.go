// Package auth manages environment and dynamically created API keys.
package auth

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/olhy-services/olhy-tiny-tunnel/internal/config"
)

// Key is a persisted API key. The plaintext key is never stored.
type Key struct {
	ID        string      `json:"id"`
	Name      string      `json:"name"`
	Role      config.Role `json:"role"`
	Prefix    string      `json:"prefix"`
	Hash      string      `json:"hash"`
	CreatedAt time.Time   `json:"created_at"`
}

// View is the public representation of a key.
type View struct {
	ID        string      `json:"id"`
	Name      string      `json:"name"`
	Role      config.Role `json:"role"`
	Prefix    string      `json:"prefix"`
	CreatedAt time.Time   `json:"created_at"`
	Source    string      `json:"source"`
}

// Manager authenticates keys and persists dynamic ones.
type Manager struct {
	mu     sync.RWMutex
	path   string
	keys   []Key
	env    []config.EnvKey
	closed bool
}

// New loads dynamic keys from dataDir and keeps environment keys in memory.
func New(dataDir string, env []config.EnvKey) (*Manager, error) {
	m := &Manager{
		path: filepath.Join(dataDir, "api-keys.json"),
		env:  env,
	}
	if raw, err := os.ReadFile(m.path); err == nil {
		if err := json.Unmarshal(raw, &m.keys); err != nil {
			return nil, fmt.Errorf("parse api keys: %w", err)
		}
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	return m, nil
}

// Enabled reports whether authentication is enforced.
func (m *Manager) Enabled() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.env) > 0 || len(m.keys) > 0
}

// hashToken returns the fixed-length SHA-256 hex digest of a token.
func hashToken(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

// Authenticate returns the role and a non-secret actor label for a token, or
// an empty role when the token is invalid.
func (m *Manager) Authenticate(token string) (config.Role, string) {
	if token == "" {
		return "", ""
	}
	hashed := hashToken(token)

	m.mu.RLock()
	defer m.mu.RUnlock()
	for i, k := range m.env {
		// Compare fixed-length digests so token length never influences timing.
		if subtle.ConstantTimeCompare([]byte(hashToken(k.Key)), []byte(hashed)) == 1 {
			return k.Role, fmt.Sprintf("env:%d", i+1)
		}
	}
	var role config.Role
	actor := ""
	for _, k := range m.keys {
		if subtle.ConstantTimeCompare([]byte(k.Hash), []byte(hashed)) == 1 {
			role = k.Role
			actor = "key:" + k.Name
		}
	}
	return role, actor
}

// Prefix returns a short, non-secret identifier for a token.
func Prefix(token string) string {
	if len(token) <= 10 {
		return "****"
	}
	return token[:10]
}

// List returns all keys without secrets.
func (m *Manager) List() (envKeys []View, dynamic []View) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for i, k := range m.env {
		envKeys = append(envKeys, View{
			ID:     fmt.Sprintf("env-%d", i+1),
			Name:   "environment",
			Role:   k.Role,
			Prefix: Prefix(k.Key),
			Source: "env",
		})
	}
	for _, k := range m.keys {
		dynamic = append(dynamic, View{
			ID:        k.ID,
			Name:      k.Name,
			Role:      k.Role,
			Prefix:    k.Prefix,
			CreatedAt: k.CreatedAt,
			Source:    "api",
		})
	}
	sort.Slice(dynamic, func(i, j int) bool { return dynamic[i].CreatedAt.Before(dynamic[j].CreatedAt) })
	return envKeys, dynamic
}

// Create generates a new API key and returns its plaintext value exactly once.
func (m *Manager) Create(name string, role config.Role) (View, string, error) {
	name = strings.TrimSpace(name)
	if name == "" || len(name) > 64 {
		return View{}, "", fmt.Errorf("key name must be between 1 and 64 characters")
	}
	if !role.Valid() {
		return View{}, "", fmt.Errorf("invalid role %q", role)
	}
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		return View{}, "", err
	}
	token := "tt_" + base64.RawURLEncoding.EncodeToString(buf)
	hash := sha256.Sum256([]byte(token))

	idBuf := make([]byte, 8)
	if _, err := rand.Read(idBuf); err != nil {
		return View{}, "", err
	}
	key := Key{
		ID:        hex.EncodeToString(idBuf),
		Name:      name,
		Role:      role,
		Prefix:    Prefix(token),
		Hash:      hex.EncodeToString(hash[:]),
		CreatedAt: time.Now().UTC(),
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	m.keys = append(m.keys, key)
	if err := m.persistLocked(); err != nil {
		m.keys = m.keys[:len(m.keys)-1]
		return View{}, "", err
	}
	return View{ID: key.ID, Name: key.Name, Role: key.Role, Prefix: key.Prefix, CreatedAt: key.CreatedAt, Source: "api"}, token, nil
}

// Delete revokes a dynamic key.
func (m *Manager) Delete(id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for i, k := range m.keys {
		if k.ID == id {
			m.keys = append(m.keys[:i], m.keys[i+1:]...)
			if err := m.persistLocked(); err != nil {
				return err
			}
			return nil
		}
	}
	return fmt.Errorf("key not found")
}

func (m *Manager) persistLocked() error {
	raw, err := json.MarshalIndent(m.keys, "", "  ")
	if err != nil {
		return err
	}
	tmp := m.path + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, m.path)
}

// Close is a no-op kept for symmetry with other components.
func (m *Manager) Close() error { return nil }
