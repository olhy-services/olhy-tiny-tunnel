// Package audit stores an append-only journal of administrative actions.
package audit

import (
	"bufio"
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// Entry is one administrative action.
type Entry struct {
	Time   time.Time `json:"time"`
	Actor  string    `json:"actor"`
	Role   string    `json:"role"`
	Action string    `json:"action"`
	Target string    `json:"target,omitempty"`
	Remote string    `json:"remote,omitempty"`
	Detail string    `json:"detail,omitempty"`
}

// Log keeps the most recent entries in memory and on disk.
type Log struct {
	mu      sync.Mutex
	path    string
	max     int
	entries []Entry
	file    *os.File
	lines   int
}

// Open loads the audit journal, keeping the last max entries.
func Open(dataDir string, max int) (*Log, error) {
	if max <= 0 {
		max = 5000
	}
	path := filepath.Join(dataDir, "audit.log")
	l := &Log{path: path, max: max}

	if f, err := os.Open(path); err == nil {
		scanner := bufio.NewScanner(f)
		scanner.Buffer(make([]byte, 0, 64<<10), 1<<20)
		for scanner.Scan() {
			var e Entry
			if json.Unmarshal(scanner.Bytes(), &e) == nil {
				l.entries = append(l.entries, e)
			}
		}
		f.Close()
		if len(l.entries) > max {
			l.entries = l.entries[len(l.entries)-max:]
			if err := l.compactLocked(); err != nil {
				return nil, err
			}
		}
	} else if !os.IsNotExist(err) {
		return nil, err
	}

	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o600)
	if err != nil {
		return nil, err
	}
	l.file = f
	l.lines = len(l.entries)
	return l, nil
}

// Append records an action.
func (l *Log) Append(e Entry) {
	if e.Time.IsZero() {
		e.Time = time.Now().UTC()
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.entries = append(l.entries, e)
	if len(l.entries) > l.max {
		l.entries = l.entries[len(l.entries)-l.max:]
	}
	if l.file != nil {
		if raw, err := json.Marshal(e); err == nil {
			if _, err := l.file.Write(append(raw, '\n')); err == nil {
				l.lines++
			}
		}
	}
	if l.lines > l.max*2 {
		_ = l.compactLocked()
	}
}

func (l *Log) compactLocked() error {
	tmp := l.path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	w := bufio.NewWriter(f)
	for _, e := range l.entries {
		raw, err := json.Marshal(e)
		if err != nil {
			f.Close()
			os.Remove(tmp)
			return err
		}
		if _, err := w.Write(append(raw, '\n')); err != nil {
			f.Close()
			os.Remove(tmp)
			return err
		}
	}
	if err := w.Flush(); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		os.Remove(tmp)
		return err
	}
	if l.file != nil {
		_ = l.file.Close()
		l.file = nil
	}
	if err := os.Rename(tmp, l.path); err != nil {
		return err
	}
	nf, err := os.OpenFile(l.path, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o600)
	if err != nil {
		return err
	}
	l.file = nf
	l.lines = len(l.entries)
	return nil
}

// List returns up to limit entries, newest first.
func (l *Log) List(limit int) []Entry {
	if limit <= 0 || limit > 1000 {
		limit = 100
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	n := len(l.entries)
	if n > limit {
		n = limit
	}
	out := make([]Entry, 0, n)
	for i := len(l.entries) - 1; i >= 0 && len(out) < n; i-- {
		out = append(out, l.entries[i])
	}
	return out
}

// Close closes the journal.
func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.file == nil {
		return nil
	}
	err := l.file.Close()
	l.file = nil
	return err
}
