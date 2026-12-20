package logstore

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Options controls one partition log.
type Options struct {
	SegmentBytes       int64
	IndexIntervalBytes int64
	RetentionMs        int64
	RetentionBytes     int64
	MaxRecordBytes     int64
}

func (o *Options) withDefaults() {
	if o.SegmentBytes <= 0 {
		o.SegmentBytes = 128 << 20
	}
	if o.IndexIntervalBytes <= 0 {
		o.IndexIntervalBytes = 4 << 10
	}
	if o.MaxRecordBytes <= 0 {
		o.MaxRecordBytes = 8 << 20
	}
	if o.RetentionMs < 0 {
		o.RetentionMs = 0
	}
	if o.RetentionBytes < 0 {
		o.RetentionBytes = 0
	}
}

// Log is a durable, append-only sequence of records split into segment files.
// All methods are safe for concurrent use.
type Log struct {
	dir  string
	opts Options

	mu         sync.RWMutex
	segs       []*segment
	active     *segment
	baseOffset int64
	nextOffset int64
	closed     bool

	// syncMu serializes fsyncs. durable is the offset below which every record
	// is known to be on disk; an fsync started after a record was written covers
	// it, so concurrent writers share one fsync (group commit).
	syncMu  sync.Mutex
	durable int64
	fsyncs  atomic.Int64 // fsyncs issued by SyncThrough, for tests
	// beforeSync, when set by a test, runs before each fsync to make it slow.
	beforeSync func()
	// failed is set by the first fsync error and makes every later write and
	// sync fail: after a failed fsync the kernel may have dropped dirty pages,
	// and a later fsync that "succeeds" does not prove they reached the disk.
	failed atomic.Pointer[syncFailure]
}

type syncFailure struct{ err error }

// ErrSyncFailed wraps the fsync error that stopped a log from accepting writes.
var ErrSyncFailed = errors.New("logstore: fsync failed, log is read-only until restart")

// Open opens (or creates) the partition log in dir.
func Open(dir string, opts Options) (*Log, error) {
	opts.withDefaults()
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, err
	}
	l := &Log{dir: dir, opts: opts}

	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var bases []int64
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), segmentFileExtension) {
			continue
		}
		base, err := strconv.ParseInt(strings.TrimSuffix(e.Name(), segmentFileExtension), 10, 64)
		if err != nil {
			continue
		}
		bases = append(bases, base)
	}
	sort.Slice(bases, func(i, j int) bool { return bases[i] < bases[j] })

	for _, base := range bases {
		seg, err := openSegment(dir, base, opts.IndexIntervalBytes, opts.MaxRecordBytes)
		if err != nil {
			_ = l.closeAllLocked()
			return nil, fmt.Errorf("open segment %d: %w", base, err)
		}
		if len(l.segs) > 0 {
			prev := l.segs[len(l.segs)-1]
			if seg.baseOffset != prev.nextOffset {
				_ = l.closeAllLocked()
				return nil, fmt.Errorf("non-contiguous log: segment %d starts at %d but previous ends at %d", base, seg.baseOffset, prev.nextOffset)
			}
		}
		if seg.maxTimestamp == 0 {
			if info, err := seg.data.Stat(); err == nil {
				seg.maxTimestamp = info.ModTime().UnixMilli()
			}
		}
		l.segs = append(l.segs, seg)
	}

	if len(l.segs) == 0 {
		seg, err := openSegment(dir, 0, opts.IndexIntervalBytes, opts.MaxRecordBytes)
		if err != nil {
			return nil, err
		}
		l.segs = append(l.segs, seg)
	}
	l.active = l.segs[len(l.segs)-1]
	l.baseOffset = l.segs[0].baseOffset
	l.nextOffset = l.active.nextOffset
	return l, nil
}

// Append writes the records, assigning offsets and timestamps. When syncWrite
// is true the active segment is fsynced before returning.
func (l *Log) Append(records []Record, syncWrite bool) ([]int64, error) {
	offsets, err := l.appendRecords(records)
	if err != nil || !syncWrite || len(offsets) == 0 {
		return offsets, err
	}
	return offsets, l.SyncThrough(offsets[len(offsets)-1] + 1)
}

func (l *Log) appendRecords(records []Record) ([]int64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil, ErrClosed
	}
	if err := l.failure(); err != nil {
		return nil, err
	}
	if len(records) == 0 {
		return nil, nil
	}

	// Validate the whole batch before writing so a bad record cannot leave a
	// partial batch behind.
	for i := range records {
		if records[i].Timestamp.IsZero() {
			records[i].Timestamp = time.Now().UTC()
		}
		size := RecordSize(&records[i])
		if size > l.opts.MaxRecordBytes {
			return nil, fmt.Errorf("%w: %d bytes (max %d)", ErrTooLarge, size, l.opts.MaxRecordBytes)
		}
		if len(records[i].Headers) > maxHeaders {
			return nil, fmt.Errorf("%w: too many headers", ErrTooLarge)
		}
		for _, h := range records[i].Headers {
			if len(h.Key) > maxHeaderKey || len(h.Value) > maxHeaderValue {
				return nil, fmt.Errorf("%w: header too large", ErrTooLarge)
			}
		}
	}

	offsets := make([]int64, len(records))
	for i := range records {
		records[i].Offset = l.nextOffset
		size := RecordSize(&records[i])
		if l.active.dataSize > 0 && l.active.dataSize+size > l.opts.SegmentBytes {
			if err := l.rotateLocked(); err != nil {
				return offsets[:i], err
			}
		}
		if _, err := l.active.append(&records[i]); err != nil {
			return offsets[:i], err
		}
		offsets[i] = l.nextOffset
		l.nextOffset++
	}
	l.enforceRetentionLocked(time.Now())
	return offsets, nil
}

// Read returns up to maxRecords records starting at offset. If offset is at or
// past the end it returns an empty slice and no error, which lets callers long
// poll. maxBytes bounds the approximate amount of data returned.
func (l *Log) Read(offset int64, maxRecords int, maxBytes int64) ([]Record, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.closed {
		return nil, ErrClosed
	}
	if offset < l.baseOffset {
		return nil, ErrOffsetOutOfRange
	}
	if offset >= l.nextOffset || maxRecords <= 0 {
		return nil, nil
	}
	if maxBytes <= 0 {
		maxBytes = 4 << 20
	}
	idx := sort.Search(len(l.segs), func(i int) bool { return l.segs[i].baseOffset > offset }) - 1
	if idx < 0 {
		idx = 0
	}
	var out []Record
	var bytes int64
	cursor := offset
	for i := idx; i < len(l.segs) && len(out) < maxRecords && bytes < maxBytes; i++ {
		seg := l.segs[i]
		if seg.nextOffset <= cursor {
			continue
		}
		recs, err := seg.read(cursor, maxRecords-len(out), maxBytes-bytes, l.opts.MaxRecordBytes)
		if err != nil {
			return out, err
		}
		out = append(out, recs...)
		for _, r := range recs {
			bytes += RecordSize(&r)
			cursor = r.Offset + 1
		}
		if len(recs) == 0 {
			break
		}
	}
	return out, nil
}

// OffsetForTimestamp returns the offset of the first retained record whose
// timestamp is at or after ts. Records are scanned in offset order, so a
// partition published with out-of-order timestamps resolves to the first
// matching record. When every retained record is older than ts it returns
// NextOffset.
func (l *Log) OffsetForTimestamp(ts time.Time) (int64, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.closed {
		return 0, ErrClosed
	}
	target := ts.UnixMilli()
	cursor := l.baseOffset
	for _, seg := range l.segs {
		if seg.nextOffset <= cursor {
			continue
		}
		for {
			recs, err := seg.read(cursor, 256, 4<<20, l.opts.MaxRecordBytes)
			if err != nil {
				return 0, err
			}
			if len(recs) == 0 {
				break
			}
			for _, rec := range recs {
				if rec.Timestamp.UnixMilli() >= target {
					return rec.Offset, nil
				}
				cursor = rec.Offset + 1
			}
		}
		if cursor < seg.nextOffset {
			cursor = seg.nextOffset
		}
	}
	return l.nextOffset, nil
}

func (l *Log) rotateLocked() error {
	if l.active.dataSize == 0 {
		return nil
	}
	// The sealed segment stops receiving writes, so this is its last chance to
	// reach the disk through the group commit path.
	if err := l.active.sync(); err != nil {
		return l.fail(err)
	}
	seg, err := openSegment(l.dir, l.nextOffset, l.opts.IndexIntervalBytes, l.opts.MaxRecordBytes)
	if err != nil {
		return err
	}
	l.segs = append(l.segs, seg)
	l.active = seg
	return nil
}

func (l *Log) enforceRetentionLocked(now time.Time) {
	if l.opts.RetentionMs <= 0 && l.opts.RetentionBytes <= 0 {
		return
	}
	for len(l.segs) > 1 {
		oldest := l.segs[0]
		expired := false
		if l.opts.RetentionMs > 0 && oldest.maxTimestamp > 0 {
			expired = now.UnixMilli()-oldest.maxTimestamp > l.opts.RetentionMs
		}
		total := l.sizeLocked()
		tooBig := l.opts.RetentionBytes > 0 && total > l.opts.RetentionBytes
		if !expired && !tooBig {
			break
		}
		if err := oldest.remove(); err != nil {
			break
		}
		l.segs = l.segs[1:]
	}
	if len(l.segs) > 0 {
		l.baseOffset = l.segs[0].baseOffset
	}
}

// EnforceRetention applies the retention policy immediately.
func (l *Log) EnforceRetention(now time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return
	}
	l.enforceRetentionLocked(now)
}

// Purge removes all records while keeping the offsets continuous: the next
// record keeps the current next offset.
func (l *Log) Purge() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrClosed
	}
	next := l.nextOffset
	for _, seg := range l.segs {
		if err := seg.remove(); err != nil {
			return err
		}
	}
	l.segs = nil
	seg, err := openSegment(l.dir, next, l.opts.IndexIntervalBytes, l.opts.MaxRecordBytes)
	if err != nil {
		return err
	}
	l.segs = []*segment{seg}
	l.active = seg
	l.baseOffset = next
	l.nextOffset = next
	return nil
}

// Sync fsyncs every record written so far.
func (l *Log) Sync() error {
	return l.SyncThrough(l.NextOffset())
}

// SyncThrough returns once every record below end is on disk. Callers that
// wrote while another fsync was running are covered by the next one, so N
// concurrent writers cost about two fsyncs instead of N.
func (l *Log) SyncThrough(end int64) error {
	l.syncMu.Lock()
	defer l.syncMu.Unlock()
	if err := l.failure(); err != nil {
		return err
	}
	if l.durable >= end {
		return nil
	}
	// fsync runs without holding l.mu so writers keep appending meanwhile;
	// they are covered by the next fsync. Records below target are in seg or
	// in older segments, which rotateLocked synced before sealing them.
	l.mu.RLock()
	if l.closed {
		l.mu.RUnlock()
		return ErrClosed
	}
	seg, target := l.active, l.nextOffset
	l.mu.RUnlock()
	l.fsyncs.Add(1)
	if l.beforeSync != nil {
		l.beforeSync()
	}
	if err := seg.sync(); err != nil {
		l.mu.RLock()
		closed, sealed := l.closed, l.active != seg
		l.mu.RUnlock()
		switch {
		case closed:
			return ErrClosed
		case sealed:
			// Rotated (and synced by rotateLocked, whose failure is sticky)
			// or purged while this fsync ran: nothing left to flush here.
			if err := l.failure(); err != nil {
				return err
			}
		default:
			return l.fail(err)
		}
	}
	l.durable = target
	return nil
}

func (l *Log) failure() error {
	if f := l.failed.Load(); f != nil {
		return f.err
	}
	return nil
}

func (l *Log) fail(err error) error {
	wrapped := fmt.Errorf("%w: %w", ErrSyncFailed, err)
	l.failed.CompareAndSwap(nil, &syncFailure{err: wrapped})
	return l.failure()
}

// Failed reports the fsync error that made the log stop accepting writes.
func (l *Log) Failed() error { return l.failure() }

// OldestOffset is the first offset still retained.
func (l *Log) OldestOffset() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.baseOffset
}

// NextOffset is the offset that will be assigned to the next record.
func (l *Log) NextOffset() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.nextOffset
}

// Stats is a point-in-time snapshot of a partition log.
type Stats struct {
	OldestOffset int64 `json:"oldest_offset"`
	NextOffset   int64 `json:"next_offset"`
	Messages     int64 `json:"messages"`
	Bytes        int64 `json:"bytes"`
	Segments     int   `json:"segments"`
}

// Stats returns a snapshot of the log.
func (l *Log) Stats() Stats {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return Stats{
		OldestOffset: l.baseOffset,
		NextOffset:   l.nextOffset,
		Messages:     l.nextOffset - l.baseOffset,
		Bytes:        l.sizeLocked(),
		Segments:     len(l.segs),
	}
}

func (l *Log) sizeLocked() int64 {
	var total int64
	for _, s := range l.segs {
		total += s.dataSize
	}
	if info, err := os.Stat(l.dir); err == nil && info.IsDir() {
		// Segment sizes are authoritative; directory scan is only a fallback.
		_ = info
	}
	return total
}

// Close syncs and closes all files.
func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil
	}
	l.closed = true
	return l.closeAllLocked()
}

func (l *Log) closeAllLocked() error {
	var first error
	for _, s := range l.segs {
		if err := s.close(); err != nil && first == nil {
			first = err
		}
	}
	l.segs = nil
	return first
}

// Delete closes the log and removes its directory.
func (l *Log) Delete() error {
	_ = l.Close()
	return os.RemoveAll(l.dir)
}

// Dir returns the log directory.
func (l *Log) Dir() string { return l.dir }

// ErrNoSegments is returned if a log has no segments (should not happen).
var ErrNoSegments = errors.New("logstore: no segments")

// SegmentPath is used by tests and operational tooling.
func (l *Log) SegmentPath(base int64) string {
	return filepath.Join(l.dir, segmentName(base)+segmentFileExtension)
}
