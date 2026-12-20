//go:build unix

package broker

import (
	"errors"
	"io"
	"log/slog"
	"testing"
)

// A second broker on the same data directory must refuse to start instead of
// writing into the same segment files; after Close the directory is free.
func TestDataDirIsLockedWhileOpen(t *testing.T) {
	cfg := testConfig(t)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	first, err := New(cfg, logger)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := New(cfg, logger); !errors.Is(err, ErrDataDirLocked) {
		t.Fatalf("second broker on the same dir: err = %v, want ErrDataDirLocked", err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	again, err := New(cfg, logger)
	if err != nil {
		t.Fatalf("reopen after Close: %v", err)
	}
	if err := again.Close(); err != nil {
		t.Fatal(err)
	}
}
