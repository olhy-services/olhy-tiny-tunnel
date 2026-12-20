//go:build !unix

package broker

import "os"

// lockDataDir is a no-op where flock is unavailable; the broker is built and
// supported on Linux and macOS, where lock_unix.go applies.
func lockDataDir(string) (*os.File, error) { return nil, nil }

func unlockDataDir(*os.File) error { return nil }
