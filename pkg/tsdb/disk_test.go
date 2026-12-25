package tsdb

import (
	"maps"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"testing"
)

// disk stands between a DB and real files, and knows which part of what was written
// would be left by a power cut. The files themselves show what a process sees, the
// page cache: that is also what another process finds if the first is only killed.
//
// It is as unkind as the systems it stands for. A file keeps what was written before
// its last successful sync. A sync that fails drops what it was to write, and the next
// one succeeds without it, as on Linux: only writing the bytes again helps. A file
// created or renamed is still in its old place unless its directory was synced since.
// One that was deleted may be back or not, so there are two outcomes to be ready for.
// The one kindness: syncing a directory again after a failure works. Its entries are in
// the journal of the file system, and one that cannot write that stops altogether.
type disk struct {
	t    testing.TB
	root string // what is above it exists for good

	files map[uint64]*image            // by inode
	dirs  map[string]map[string]*image // the durable entries, by path below root

	// before is called ahead of every operation. An error makes it fail.
	before func(op string) error
}

// image is the durable side of a file. A nil image in a directory is a directory.
type image struct {
	data    []byte
	pending []span // written, not synced
}

type span struct {
	off int64
	b   []byte
}

func newDisk(t testing.TB) *disk {
	return &disk{t: t, root: t.TempDir(), files: map[uint64]*image{}, dirs: map[string]map[string]*image{},
		before: func(string) error { return nil }}
}

// db is where the database goes: two levels down, so that creating the directories
// is part of what is tested.
func (d *disk) db() string { return filepath.Join(d.root, "data", "metrics") }

func (d *disk) options(o Options) Options {
	o.write, o.sync, o.syncDir = d.write, d.sync, d.syncDir
	o.hook = func(point string) { _ = d.before(point) }
	return o
}

func inode(st os.FileInfo) uint64 { return st.Sys().(*syscall.Stat_t).Ino }

func (d *disk) stat(f *os.File) os.FileInfo {
	d.t.Helper()
	st, err := f.Stat()
	if err != nil {
		d.t.Fatal(err)
	}
	return st
}

func (d *disk) write(f *os.File, b []byte) (int, error) {
	fail := d.before("write")
	if fail != nil {
		b = b[:len(b)/2] // a full disk takes part of it
	}
	st := d.stat(f)
	if st.Size() == 0 { // a new file, perhaps with the inode of a deleted one
		d.files[inode(st)] = &image{}
	}
	off, err := f.Seek(0, 1)
	if err != nil {
		return 0, err
	}
	n, err := f.Write(b)
	img := d.files[inode(st)]
	img.pending = append(img.pending, span{off, slices.Clone(b[:n])})
	if fail != nil {
		err = fail
	}
	return n, err
}

func (d *disk) sync(f *os.File) error {
	st := d.stat(f)
	img := d.files[inode(st)]
	if img == nil {
		img = &image{}
		d.files[inode(st)] = img
	}
	err := d.before("sync") // a kill at this point still leaves them pending
	pending := img.pending
	img.pending = nil
	if err != nil {
		return err
	}
	data := make([]byte, st.Size())
	copy(data, img.data)
	for _, s := range pending {
		if s.off < int64(len(data)) {
			copy(data[s.off:], s.b)
		}
	}
	img.data = data
	return nil
}

func (d *disk) syncDir(dir string) error {
	rel, err := filepath.Rel(d.root, dir)
	if err != nil || !filepath.IsLocal(rel) {
		return nil
	}
	if err := d.before("sync directory"); err != nil {
		return err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	listed := map[string]*image{}
	for _, e := range entries {
		listed[e.Name()] = nil
		if e.IsDir() {
			continue
		}
		st, err := e.Info()
		if err != nil {
			return err
		}
		if d.files[inode(st)] == nil {
			d.files[inode(st)] = &image{}
		}
		listed[e.Name()] = d.files[inode(st)]
	}
	d.dirs[rel] = listed
	return nil
}

// kill returns a disk as the next process finds it if this one is killed now: the
// same files, with the same part of them durable.
func (d *disk) kill() *disk {
	d.t.Helper()
	k := newDisk(d.t)
	k.root = snapshot(d.t, d.root)
	copies := map[*image]*image{nil: nil}
	clone := func(img *image) *image {
		if _, ok := copies[img]; !ok {
			copies[img] = &image{data: img.data, pending: slices.Clone(img.pending)}
		}
		return copies[img]
	}
	for dir, entries := range d.dirs {
		k.dirs[dir] = map[string]*image{}
		for name, img := range entries {
			k.dirs[dir][name] = clone(img)
		}
	}
	d.eachFile(func(rel string, st os.FileInfo) {
		img := d.files[inode(st)]
		if img == nil {
			return
		}
		to, err := os.Stat(filepath.Join(k.root, rel))
		if err != nil {
			d.t.Fatal(err)
		}
		k.files[inode(to)] = clone(img)
	})
	return k
}

func (d *disk) eachFile(fn func(rel string, st os.FileInfo)) {
	d.t.Helper()
	err := filepath.Walk(d.root, func(path string, st os.FileInfo, err error) error {
		if err == nil && !st.IsDir() {
			rel, _ := filepath.Rel(d.root, path)
			fn(rel, st)
		}
		return err
	})
	if err != nil {
		d.t.Fatal(err)
	}
}

// powerCuts returns what a power cut now can leave: only what was durable, in one case
// with the files that were deleted since their directory was synced, in the other
// without. It is one disk if there are none.
func (d *disk) powerCuts() []*disk {
	d.t.Helper()
	live := map[*image]bool{nil: true}
	d.eachFile(func(_ string, st os.FileInfo) { live[d.files[inode(st)]] = true })
	for _, entries := range d.dirs {
		for _, img := range entries {
			if !live[img] {
				all := maps.Clone(live)
				for _, entries := range d.dirs {
					for _, img := range entries {
						all[img] = true
					}
				}
				return []*disk{d.powerCut(all), d.powerCut(live)}
			}
		}
	}
	return []*disk{d.powerCut(live)}
}

// powerCut returns a disk with the durable part of these files.
func (d *disk) powerCut(keep map[*image]bool) *disk {
	d.t.Helper()
	p := newDisk(d.t)
	var restore func(rel string)
	restore = func(rel string) {
		p.dirs[rel] = map[string]*image{}
		for _, name := range slices.Sorted(maps.Keys(d.dirs[rel])) {
			img, path := d.dirs[rel][name], filepath.Join(p.root, rel, name)
			if !keep[img] {
				continue
			}
			if img == nil {
				if err := os.Mkdir(path, 0o700); err != nil {
					d.t.Fatal(err)
				}
				p.dirs[rel][name] = nil
				restore(filepath.Join(rel, name))
				continue
			}
			if err := os.WriteFile(path, img.data, 0o600); err != nil {
				d.t.Fatal(err)
			}
			st, err := os.Stat(path)
			if err != nil {
				d.t.Fatal(err)
			}
			restored := &image{data: img.data}
			p.files[inode(st)], p.dirs[rel][name] = restored, restored
		}
	}
	restore(".")
	return p
}
