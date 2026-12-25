//go:build darwin || linux

package tsdb

import (
	"fmt"
	"os"
	"syscall"
)

// lockDir takes the lock file at path, so that two processes cannot write to one
// data directory. The kernel releases it when the process ends, however it ends.
func lockDir(path string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("the data directory is in use by another process: %s: %w", path, err)
	}
	return f, nil
}
