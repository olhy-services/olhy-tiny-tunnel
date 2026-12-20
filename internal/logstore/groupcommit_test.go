package logstore

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

// Concurrent durable writers share fsyncs, and every record they were
// acknowledged for is readable after a reopen.
func TestGroupCommitSharesFsyncsAndKeepsEveryRecord(t *testing.T) {
	dir := t.TempDir()
	l, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	// A temp dir may sit on tmpfs, where fsync is instant and writers rarely
	// overlap; a disk-like fsync makes the sharing observable.
	l.beforeSync = func() { time.Sleep(time.Millisecond) }
	const writers, perWriter = 32, 20
	var wg sync.WaitGroup
	errs := make(chan error, writers)
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				v := []byte(fmt.Sprintf("w%d-%d", w, i))
				if _, err := l.Append([]Record{{Value: v}}, true); err != nil {
					errs <- err
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	total := int64(writers * perWriter)
	if got := l.fsyncs.Load(); got >= total {
		t.Fatalf("issued %d fsyncs for %d durable writes; concurrent writers should share them", got, total)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	l, err = Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	recs, err := l.Read(0, int(total)+1, 1<<30)
	if err != nil {
		t.Fatal(err)
	}
	if int64(len(recs)) != total {
		t.Fatalf("reopened log has %d records, want %d", len(recs), total)
	}
	seen := make(map[string]bool, total)
	for i, r := range recs {
		if r.Offset != int64(i) {
			t.Fatalf("record %d has offset %d", i, r.Offset)
		}
		seen[string(r.Value)] = true
	}
	if int64(len(seen)) != total {
		t.Fatalf("%d distinct values, want %d", len(seen), total)
	}
}

// After an fsync fails the log refuses writes for good: a later fsync that
// returns nil would not prove the earlier pages reached the disk.
func TestFsyncFailureStopsWrites(t *testing.T) {
	l, err := Open(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	offsets, err := l.Append([]Record{{Value: []byte("written, not yet synced")}}, false)
	if err != nil {
		t.Fatal(err)
	}
	// Simulate a disk error: fsync on a closed descriptor fails.
	l.mu.Lock()
	_ = l.active.data.Close()
	l.mu.Unlock()

	if err := l.SyncThrough(offsets[0] + 1); !errors.Is(err, ErrSyncFailed) {
		t.Fatalf("sync: err = %v, want ErrSyncFailed", err)
	}
	if _, err := l.Append([]Record{{Value: []byte("later")}}, false); !errors.Is(err, ErrSyncFailed) {
		t.Fatalf("append after fsync failure: err = %v, want ErrSyncFailed", err)
	}
	if err := l.Sync(); !errors.Is(err, ErrSyncFailed) {
		t.Fatalf("later sync: err = %v, want ErrSyncFailed", err)
	}
	if l.Failed() == nil {
		t.Fatal("Failed() = nil after fsync failure")
	}
}
