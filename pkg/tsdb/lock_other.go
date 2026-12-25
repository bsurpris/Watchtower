//go:build !darwin && !linux

package tsdb

import "os"

// lockDir only creates the file: there is no lock on this platform.
func lockDir(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
}
