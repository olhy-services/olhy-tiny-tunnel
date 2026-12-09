package broker

import (
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/olhy-services/olhy-tiny-tunnel/internal/logstore"
)

// MsgIDHeader is the reserved record header that persists a message id. Only
// the broker writes it, from PublishMessage.MsgID; a client header with this
// key is rejected by the API.
const MsgIDHeader = "x-msg-id"

// MaxMsgIDBytes bounds a msg_id accepted by the broker.
const MaxMsgIDBytes = 256

// ValidateMsgID rejects ids that cannot be deduplicated safely. An empty id
// means "no id" and is always valid.
func ValidateMsgID(id string) error {
	if id == "" {
		return nil
	}
	if !utf8.ValidString(id) {
		return fmt.Errorf("%w: msg_id must be valid UTF-8", ErrInvalid)
	}
	if len(id) > MaxMsgIDBytes {
		return fmt.Errorf("%w: msg_id is longer than %d bytes", ErrInvalid, MaxMsgIDBytes)
	}
	for _, r := range id {
		if r < 0x20 || r == 0x7f {
			return fmt.Errorf("%w: msg_id cannot contain control characters", ErrInvalid)
		}
	}
	return nil
}

// withMsgID returns a copy of headers carrying exactly one reserved header when
// id is set, and none when it is empty. The caller never supplies this header.
func withMsgID(headers []logstore.Header, id string) []logstore.Header {
	out := make([]logstore.Header, 0, len(headers)+1)
	for _, h := range headers {
		if h.Key == MsgIDHeader {
			continue
		}
		out = append(out, h)
	}
	if id != "" {
		out = append(out, logstore.Header{Key: MsgIDHeader, Value: id})
	}
	return out
}

// MsgIDFromHeaders reads the reserved header from a stored record.
func MsgIDFromHeaders(headers []logstore.Header) string {
	for _, h := range headers {
		if h.Key == MsgIDHeader {
			return h.Value
		}
	}
	return ""
}

// dedupeEntry remembers where a message id was stored until the window closes.
type dedupeEntry struct {
	result  PublishResult
	expires time.Time
}

// dedupeExpiry queues one entry for removal. Entries expire in insertion
// order because the window is fixed.
type dedupeExpiry struct {
	key     string
	expires time.Time
}

// dedupeLock serializes publishes that share one msg_id, so two concurrent
// requests cannot both append the same message.
type dedupeLock struct {
	mu   sync.Mutex
	refs int
}

// dedupeCache is a bounded window of recently published message ids. The index
// is in memory only: after a restart the window is empty and duplicates from
// before the restart are accepted again. ADR 0010 records that decision.
type dedupeCache struct {
	window time.Duration

	mu     sync.Mutex
	values map[string]dedupeEntry
	// expiring is a FIFO of keys ordered by expiration; prune consumes it from
	// the front instead of scanning the whole map.
	expiring []dedupeExpiry
	locks    map[string]*dedupeLock
}

// newDedupeCache returns nil when the window is disabled.
func newDedupeCache(window time.Duration) *dedupeCache {
	if window <= 0 {
		return nil
	}
	return &dedupeCache{
		window: window,
		values: map[string]dedupeEntry{},
		locks:  map[string]*dedupeLock{},
	}
}

func (d *dedupeCache) acquire(key string) *dedupeLock {
	d.mu.Lock()
	l := d.locks[key]
	if l == nil {
		l = &dedupeLock{}
		d.locks[key] = l
	}
	l.refs++
	d.mu.Unlock()
	l.mu.Lock()
	return l
}

func (d *dedupeCache) release(key string, l *dedupeLock) {
	l.mu.Unlock()
	d.mu.Lock()
	l.refs--
	if l.refs == 0 {
		delete(d.locks, key)
	}
	d.mu.Unlock()
}

func (d *dedupeCache) lookup(key string, now time.Time) (PublishResult, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	entry, ok := d.values[key]
	if !ok || !now.Before(entry.expires) {
		return PublishResult{}, false
	}
	return entry.result, true
}

func (d *dedupeCache) store(key string, result PublishResult, now time.Time) {
	d.mu.Lock()
	entry := dedupeEntry{result: result, expires: now.Add(d.window)}
	d.values[key] = entry
	d.expiring = append(d.expiring, dedupeExpiry{key: key, expires: entry.expires})
	d.mu.Unlock()
}

// prune forgets every entry whose window elapsed.
func (d *dedupeCache) prune(now time.Time) {
	d.mu.Lock()
	defer d.mu.Unlock()
	i := 0
	for ; i < len(d.expiring); i++ {
		item := d.expiring[i]
		if now.Before(item.expires) {
			break
		}
		// A key stored again after its first window elapsed has a newer
		// entry; only the matching generation is removed.
		if cur, ok := d.values[item.key]; ok && cur.expires.Equal(item.expires) {
			delete(d.values, item.key)
		}
	}
	if i == 0 {
		return
	}
	d.expiring = d.expiring[i:]
	// Reclaim the backing array once the consumed prefix dominates.
	if cap(d.expiring) > 1024 && len(d.expiring)*2 < cap(d.expiring) {
		d.expiring = append([]dedupeExpiry(nil), d.expiring...)
	}
}

func (d *dedupeCache) size() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.values)
}

// clearTopic forgets every id stored for one topic, so deleting or purging a
// topic cannot return a stale location.
func (d *dedupeCache) clearTopic(topic string) {
	if d == nil {
		return
	}
	prefix := topic + "\x00"
	d.mu.Lock()
	defer d.mu.Unlock()
	for key := range d.values {
		if strings.HasPrefix(key, prefix) {
			delete(d.values, key)
		}
	}
}

// dedupeHeld pairs a locked key with its lock for release.
type dedupeHeld struct {
	key  string
	lock *dedupeLock
}

// lockKeys locks every distinct key in sorted order, so concurrent batches
// cannot deadlock, and returns the locks that must be released.
func (d *dedupeCache) lockKeys(keys []string) []dedupeHeld {
	if len(keys) == 0 {
		return nil
	}
	sorted := append([]string(nil), keys...)
	sort.Strings(sorted)
	locks := make([]dedupeHeld, 0, len(sorted))
	var last string
	for i, key := range sorted {
		if i > 0 && key == last {
			continue
		}
		last = key
		locks = append(locks, dedupeHeld{key: key, lock: d.acquire(key)})
	}
	return locks
}

func (d *dedupeCache) unlockKeys(locks []dedupeHeld) {
	for _, held := range locks {
		d.release(held.key, held.lock)
	}
}
