package broker

import (
	"bufio"
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"sync"
)

// offsetStore persists committed offsets for one (group, topic) pair as a small
// append-only journal that is compacted on open and when it grows.
type offsetStore struct {
	mu       sync.Mutex
	path     string
	file     *os.File
	values   map[int]int64
	lines    int
	syncMode bool
	closed   bool
}

type offsetLine struct {
	Partition int   `json:"p"`
	Offset    int64 `json:"o"`
}

func openOffsetStore(path string, syncMode bool) (*offsetStore, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	s := &offsetStore{path: path, values: map[int]int64{}, syncMode: syncMode}
	if f, err := os.Open(path); err == nil {
		scanner := bufio.NewScanner(f)
		scanner.Buffer(make([]byte, 0, 64<<10), 1<<20)
		for scanner.Scan() {
			line := scanner.Bytes()
			if len(line) == 0 {
				continue
			}
			var ol offsetLine
			if err := json.Unmarshal(line, &ol); err != nil {
				continue // torn/partial line
			}
			s.values[ol.Partition] = ol.Offset
		}
		if err := scanner.Err(); err != nil {
			f.Close()
			return nil, err
		}
		f.Close()
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	if err := s.compactLocked(); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	s.file = f
	return s, nil
}

func (s *offsetStore) compactLocked() error {
	tmp := s.path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	keys := make([]int, 0, len(s.values))
	for k := range s.values {
		keys = append(keys, k)
	}
	sort.Ints(keys)
	bw := bufio.NewWriter(f)
	for _, k := range keys {
		line, err := json.Marshal(offsetLine{Partition: k, Offset: s.values[k]})
		if err != nil {
			f.Close()
			os.Remove(tmp)
			return err
		}
		if _, err := bw.Write(append(line, '\n')); err != nil {
			f.Close()
			os.Remove(tmp)
			return err
		}
	}
	if err := bw.Flush(); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if s.syncMode {
		if err := f.Sync(); err != nil {
			f.Close()
			os.Remove(tmp)
			return err
		}
	}
	if err := f.Close(); err != nil {
		os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, s.path); err != nil {
		os.Remove(tmp)
		return err
	}
	s.lines = len(keys)
	return nil
}

func (s *offsetStore) get(partition int) (int64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.values[partition]
	return v, ok
}

func (s *offsetStore) set(partition int, offset int64) error {
	return s.write(partition, offset, false)
}

// setForce allows moving an offset backwards (used by admin resets).
func (s *offsetStore) setForce(partition int, offset int64) error {
	return s.write(partition, offset, true)
}

func (s *offsetStore) write(partition int, offset int64, force bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	if current, ok := s.values[partition]; ok {
		if current == offset {
			return nil
		}
		if !force && current > offset {
			return nil
		}
	}
	s.values[partition] = offset
	if s.file == nil {
		return nil
	}
	line, err := json.Marshal(offsetLine{Partition: partition, Offset: offset})
	if err != nil {
		return err
	}
	if _, err := s.file.Write(append(line, '\n')); err != nil {
		return err
	}
	if s.syncMode {
		if err := s.file.Sync(); err != nil {
			return err
		}
	}
	s.lines++
	if s.lines > 20000 {
		if err := s.file.Close(); err != nil {
			return err
		}
		if err := s.compactLocked(); err != nil {
			s.file = nil
			return err
		}
		f, err := os.OpenFile(s.path, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o644)
		if err != nil {
			s.file = nil
			return err
		}
		s.file = f
	}
	return nil
}

func (s *offsetStore) sync() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.file == nil {
		return nil
	}
	return s.file.Sync()
}

func (s *offsetStore) close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	_ = s.compactLocked()
	if s.file != nil {
		return s.file.Close()
	}
	return nil
}

func offsetStorePath(root, group, topic string) string {
	return filepath.Join(root, "groups", group, topic, "offsets.jsonl")
}
