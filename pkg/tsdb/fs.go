package tsdb

import (
	"cmp"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
)

// syncDir is the default of Options.syncDir.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}

// mkdirAll creates dir and its missing parents, durably.
func mkdirAll(dir string, syncDir func(string) error) error {
	parent := filepath.Dir(dir)
	if parent == dir {
		return nil
	}
	if err := mkdirAll(parent, syncDir); err != nil {
		return err
	}
	if st, err := os.Stat(dir); err == nil && st.IsDir() {
		// An earlier process may have created it and ended before it was synced.
		if err := syncDir(parent); err != nil && !cannotSync(err) {
			return err
		}
		return nil
	}
	if err := os.Mkdir(dir, 0o700); err != nil {
		return err
	}
	return syncDir(parent)
}

// cannotSync reports whether a directory failed to sync because it is not ours or is
// on a read-only filesystem, where we cannot have created anything either. Some of
// those do not know how to sync, which is EINVAL.
func cannotSync(err error) bool {
	return errors.Is(err, os.ErrPermission) || errors.Is(err, errors.ErrUnsupported) ||
		errors.Is(err, syscall.EROFS) || errors.Is(err, syscall.EINVAL)
}

// numbered is a file named by a number, such as 00000012.wal.
type numbered struct {
	seq  uint64
	path string
}

func numberedPath(dir string, seq uint64, ext string) string {
	return filepath.Join(dir, fmt.Sprintf("%08d%s", seq, ext))
}

// listNumbered returns the files in dir with the given extension, lowest number
// first, and the highest number any file starts with, whatever its extension, so
// that a number is not used again while something is left of the file that had it.
func listNumbered(dir, ext string) (files []numbered, highest uint64, err error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, 0, err
	}
	for _, e := range entries {
		number, rest, _ := strings.Cut(e.Name(), ".")
		seq, err := strconv.ParseUint(number, 10, 64)
		if err != nil {
			continue // not one of ours
		}
		highest = max(highest, seq)
		if "."+rest == ext {
			files = append(files, numbered{seq, filepath.Join(dir, e.Name())})
		}
	}
	slices.SortFunc(files, func(a, b numbered) int { return cmp.Compare(a.seq, b.seq) })
	return files, highest, nil
}
