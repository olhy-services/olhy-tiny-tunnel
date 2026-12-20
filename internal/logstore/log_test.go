package logstore

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func testOpts() Options {
	return Options{
		SegmentBytes:       1024,
		IndexIntervalBytes: 128,
		MaxRecordBytes:     4096,
	}
}

func TestAppendRead(t *testing.T) {
	dir := t.TempDir()
	l, err := Open(dir, testOpts())
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	now := time.Now().UTC().Truncate(time.Millisecond)
	recs := make([]Record, 100)
	for i := range recs {
		recs[i] = Record{
			Timestamp: now.Add(time.Duration(i) * time.Millisecond),
			Key:       []byte("key-" + string(rune('a'+i%26))),
			Value:     []byte("value"),
			Headers:   []Header{{Key: "n", Value: "v"}},
		}
	}
	offsets, err := l.Append(recs, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(offsets) != 100 || offsets[0] != 0 || offsets[99] != 99 {
		t.Fatalf("unexpected offsets: %v", offsets[:3])
	}
	if got := l.NextOffset(); got != 100 {
		t.Fatalf("next offset = %d", got)
	}

	got, err := l.Read(10, 5, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 5 {
		t.Fatalf("want 5 records, got %d", len(got))
	}
	for i, r := range got {
		if r.Offset != int64(10+i) {
			t.Fatalf("record %d offset = %d", i, r.Offset)
		}
		if string(r.Value) != "value" {
			t.Fatalf("value = %q", r.Value)
		}
		if len(r.Headers) != 1 || r.Headers[0].Key != "n" {
			t.Fatalf("headers = %+v", r.Headers)
		}
	}
	if !got[0].Timestamp.Equal(now.Add(10 * time.Millisecond)) {
		t.Fatalf("timestamp = %v", got[0].Timestamp)
	}

	if _, err := l.Read(-1, 5, 1<<20); err != ErrOffsetOutOfRange {
		t.Fatalf("expected out of range, got %v", err)
	}
	empty, err := l.Read(100, 5, 1<<20)
	if err != nil || len(empty) != 0 {
		t.Fatalf("read past end: %v %v", empty, err)
	}
}

func TestReopenAndContinue(t *testing.T) {
	dir := t.TempDir()
	opts := testOpts()
	l, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.Append([]Record{{Value: []byte("one")}, {Value: []byte("two")}}, true); err != nil {
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	l2, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer l2.Close()
	if got := l2.NextOffset(); got != 2 {
		t.Fatalf("next offset after reopen = %d", got)
	}
	offs, err := l2.Append([]Record{{Value: []byte("three")}}, false)
	if err != nil || len(offs) != 1 || offs[0] != 2 {
		t.Fatalf("append after reopen: %v %v", offs, err)
	}
	recs, err := l2.Read(0, 10, 1<<20)
	if err != nil || len(recs) != 3 {
		t.Fatalf("read all: %d %v", len(recs), err)
	}
	if string(recs[2].Value) != "three" {
		t.Fatalf("last value = %q", recs[2].Value)
	}
}

func TestTornTailRecovery(t *testing.T) {
	dir := t.TempDir()
	opts := testOpts()
	l, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.Append([]Record{{Value: []byte("a")}, {Value: []byte("b")}}, true); err != nil {
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	// Simulate a crash in the middle of writing the next record.
	path := l.SegmentPath(0)
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte{0, 0, 0, 0, 0, 0, 0, 9, 1, 2}); err != nil {
		t.Fatal(err)
	}
	f.Close()

	l2, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer l2.Close()
	if got := l2.NextOffset(); got != 2 {
		t.Fatalf("next offset after recovery = %d", got)
	}
	recs, err := l2.Read(0, 10, 1<<20)
	if err != nil || len(recs) != 2 || string(recs[1].Value) != "b" {
		t.Fatalf("records after recovery: %+v err=%v", recs, err)
	}
	if _, err := l2.Append([]Record{{Value: []byte("c")}}, false); err != nil {
		t.Fatal(err)
	}
	recs, _ = l2.Read(2, 10, 1<<20)
	if len(recs) != 1 || string(recs[0].Value) != "c" {
		t.Fatalf("append after recovery: %+v", recs)
	}
}

func TestRotationAndRetention(t *testing.T) {
	dir := t.TempDir()
	opts := testOpts()
	opts.SegmentBytes = 200
	opts.RetentionBytes = 450
	l, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	for i := 0; i < 50; i++ {
		payload := bytes.Repeat([]byte("x"), 40)
		if _, err := l.Append([]Record{{Value: payload}}, false); err != nil {
			t.Fatal(err)
		}
	}
	st := l.Stats()
	if st.Segments < 2 {
		t.Fatalf("expected rotation, segments=%d", st.Segments)
	}
	if st.OldestOffset == 0 {
		t.Fatalf("retention did not remove old segments: %+v", st)
	}
	// Reading from the oldest retained offset must work, reading older must not.
	if _, err := l.Read(st.OldestOffset, 1, 1<<20); err != nil {
		t.Fatalf("read oldest: %v", err)
	}
	if _, err := l.Read(0, 1, 1<<20); err != ErrOffsetOutOfRange {
		t.Fatalf("expected out of range for expired offset, got %v", err)
	}
}

func TestPurgeKeepsOffsets(t *testing.T) {
	dir := t.TempDir()
	l, err := Open(dir, testOpts())
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if _, err := l.Append([]Record{{Value: []byte("a")}, {Value: []byte("b")}}, false); err != nil {
		t.Fatal(err)
	}
	if err := l.Purge(); err != nil {
		t.Fatal(err)
	}
	if st := l.Stats(); st.OldestOffset != 2 || st.NextOffset != 2 || st.Messages != 0 {
		t.Fatalf("stats after purge: %+v", st)
	}
	offs, err := l.Append([]Record{{Value: []byte("c")}}, false)
	if err != nil || offs[0] != 2 {
		t.Fatalf("append after purge: %v %v", offs, err)
	}
}

func TestFilesCreated(t *testing.T) {
	dir := t.TempDir()
	l, err := Open(dir, testOpts())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.Append([]Record{{Value: []byte("a")}}, true); err != nil {
		t.Fatal(err)
	}
	l.Close()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) < 2 {
		t.Fatalf("expected segment and index files, got %d", len(entries))
	}
	for _, e := range entries {
		if filepath.Ext(e.Name()) != ".log" && filepath.Ext(e.Name()) != ".index" {
			t.Fatalf("unexpected file %q", e.Name())
		}
	}
}

func TestOffsetForTimestamp(t *testing.T) {
	l, err := Open(t.TempDir(), testOpts())
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	base := time.Now().UTC().Truncate(time.Millisecond)
	for i := 0; i < 10; i++ {
		if _, err := l.Append([]Record{{
			Timestamp: base.Add(time.Duration(i) * time.Second),
			Value:     []byte("v"),
		}}, false); err != nil {
			t.Fatal(err)
		}
	}

	cases := []struct {
		name string
		at   time.Time
		want int64
	}{
		{"before first", base.Add(-time.Second), 0},
		{"exact", base.Add(3 * time.Second), 3},
		{"between", base.Add(4500 * time.Millisecond), 5},
		{"after last", base.Add(time.Hour), 10},
	}
	for _, tc := range cases {
		got, err := l.OffsetForTimestamp(tc.at)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if got != tc.want {
			t.Fatalf("%s: got %d, want %d", tc.name, got, tc.want)
		}
	}
}

func TestFilesArePrivate(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "partition")
	l, err := Open(dir, testOpts())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.Append([]Record{{Value: []byte("secret")}}, true); err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		info, err := e.Info()
		if err != nil {
			t.Fatal(err)
		}
		if perm := info.Mode().Perm(); perm != 0o600 {
			t.Fatalf("file %s permissions = %o, want 600", e.Name(), perm)
		}
	}
	if info, err := os.Stat(dir); err != nil {
		t.Fatal(err)
	} else if perm := info.Mode().Perm(); perm != 0o750 {
		t.Fatalf("dir permissions = %o, want 750", perm)
	}
}
