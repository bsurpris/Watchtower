package tsdb

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

// These tests are about data that a dead process wrote and never synced. The next one
// can read it, but it must not rely on it before it is durable: neither to call a
// sample a repeat, nor to delete the log because of a segment.

// restartRetryPowerCut goes on from the disk of a dead process: a restart, the same
// write again, which must be acknowledged, and then a power cut.
func restartRetryPowerCut(t *testing.T, m *model, d *disk, batch []Series) {
	t.Helper()
	m.disk = d
	db := m.open()
	mustAppend(t, db, "a", batch)
	for _, s := range batch {
		m.want["a"][fmt.Sprint(s.Labels)] = s.Samples
	}
	m.checkPowerCut("power cut after the retry was acknowledged", m.want)
}

func TestKilledBeforeSyncThenPowerCut(t *testing.T) {
	m := newModel(t, 1)
	db := m.open()
	var killed *disk
	m.during(1, func(op string) {
		if op == "wal written" {
			killed = m.disk.kill()
		}
	})
	batch := one(named("m"), Sample{m.clock.ms(), 1})
	mustAppend(t, db, "a", batch)
	restartRetryPowerCut(t, m, killed, batch)
}

func TestFailedSyncThenPowerCut(t *testing.T) {
	m := newModel(t, 1)
	db := m.open()
	mustAppend(t, db, "b", one(named("m"), Sample{m.clock.ms(), 1})) // so that the file is there
	m.want["b"][fmt.Sprint(named("m"))] = []Sample{{m.clock.ms(), 1}}
	m.disk.before = func(op string) error {
		if op == "sync" {
			return syscall.EIO
		}
		return nil
	}
	batch := one(named("m"), Sample{m.clock.ms(), 1})
	if _, err := db.Append(t.Context(), "a", batch); !errors.Is(err, ErrFailed) {
		t.Fatalf("Append: %v, want ErrFailed", err)
	}
	_ = db.Close()

	// As long as syncing fails, so does opening.
	if db, err := Open(m.disk.db(), m.disk.options(m.opts)); !errors.Is(err, syscall.EIO) {
		if err == nil {
			_ = db.Close()
		}
		t.Fatalf("Open: %v, want EIO", err)
	}
	m.disk.before = func(string) error { return nil }
	restartRetryPowerCut(t, m, m.disk, batch)
}

func TestKilledAfterRenameThenPowerCut(t *testing.T) {
	m := newModel(t, 1)
	db := m.open()
	key := fmt.Sprint(named("m"))
	for i := range int64(20) {
		s := Sample{m.clock.ms() + i, float64(i)}
		mustAppend(t, db, "a", one(named("m"), s))
		m.want["a"][key] = append(m.want["a"][key], s)
	}
	var killed *disk
	m.during(1, func(op string) {
		if op == "segment renamed" {
			killed = m.disk.kill()
		}
	})
	m.clock.set(start.Add(5 * time.Hour))
	maintain(t, db)

	m.disk = killed
	// Unless the new name of the segment can be made durable, the log must stay.
	log := files(t, m.disk.db(), walExt)
	opts := m.disk.options(manualOptions(m.opts))
	opts.syncDir = func(dir string) error {
		if filepath.Base(dir) == "segments" {
			return syscall.EIO
		}
		return m.disk.syncDir(dir)
	}
	if db, err := Open(m.disk.db(), opts); !errors.Is(err, syscall.EIO) {
		if err == nil {
			_ = db.Close()
		}
		t.Fatalf("Open: %v, want EIO", err)
	}
	if left := files(t, m.disk.db(), walExt); len(log) == 0 || len(left) != len(log) {
		t.Fatalf("an Open that failed left %v of %v", left, log)
	}

	_ = m.open()
	if left := files(t, m.disk.db(), walExt); len(left) != 0 {
		t.Fatalf("the restart kept %v, so this tests nothing", left)
	}
	m.checkPowerCut("power cut after the restart", m.want)
}

// script is a fixed series of writes over two windows, with maintenance after each,
// that touches every kind of disk operation.
type script struct {
	t     *testing.T
	clock *fakeClock
	opts  Options
	acked int // writes acknowledged
}

const scriptWrites = 9

func newScript(t *testing.T) *script {
	s := &script{t: t, clock: newClock()}
	s.opts = Options{Now: s.clock.now, WALFileSize: 250} // a few records to a file
	return s
}

// batch is the write number i: a sample for a series that is always there, and for one
// that is new.
func (s *script) batch(i int) []Series {
	ts := start.UnixMilli() + int64(i)*30*minute
	return []Series{{named("steady"), []Sample{{ts, float64(i)}}}, {named("new", "i", fmt.Sprint(i)), []Sample{{ts, 1}}}}
}

// at moves the clock to where it is after write number i. The last ones find the
// windows closed.
func (s *script) at(i int) {
	s.clock.set(start.Add(time.Duration(i) * 30 * time.Minute))
	if i == scriptWrites-1 {
		s.clock.set(start.Add(8 * time.Hour))
	}
}

// checkPowerCut compares what a power cut now can leave with the first n writes, or any
// other of ns.
func (s *script) checkPowerCut(what string, d *disk, ns ...int) {
	s.t.Helper()
	for _, left := range d.powerCuts() {
		s.check(what, left, ns...)
	}
}

func (s *script) check(what string, d *disk, ns ...int) {
	s.t.Helper()
	db := open(s.t, d.db(), d.options(s.opts))
	defer db.Close()
	got := mustQuery(s.t, db, "a")
	problem := ""
	for _, n := range ns {
		want := contents{}
		for i := range n {
			for _, sr := range s.batch(i) {
				key := fmt.Sprint(sr.Labels)
				want[key] = append(want[key], sr.Samples...)
			}
		}
		if problem = diff(got, want); problem == "" {
			if raw := rawSamples(s.t, db); raw != want.samples() {
				s.t.Fatalf("%s: %d samples stored for %d", what, raw, want.samples())
			}
			return
		}
	}
	s.t.Fatalf("%s: %d writes were acknowledged: %s", what, ns[0], problem)
}

// run does the whole script on d. watch, if set, is called ahead of every operation.
func (s *script) run(d *disk, watch func(op string)) {
	s.t.Helper()
	d.before = func(op string) error { watch(op); return nil }
	db := open(s.t, d.db(), d.options(s.opts))
	for i := range scriptWrites {
		s.at(i)
		mustAppend(s.t, db, "a", s.batch(i))
		s.acked = i + 1
		maintain(s.t, db)
	}
	watch("the end")
	_ = db.Close()
}

// death is the disk of a process that was killed.
type death struct {
	op    string
	disk  *disk
	acked int
	now   time.Time
}

// recover opens what a dead process left and checks that everything the clients were
// ever told holds after a power cut: at once, after the write that was in progress is
// sent again, and after maintenance. watch sees the operations of the opening.
func (s *script) recover(d death, watch func(op string)) {
	s.t.Helper()
	s.clock.set(d.now)
	if watch != nil {
		d.disk.before = func(op string) error { watch(op); return nil }
	}
	db := open(s.t, d.disk.db(), d.disk.options(s.opts))
	d.disk.before = func(string) error { return nil }
	defer db.Close()
	s.checkPowerCut(d.op+", restart, power cut", d.disk, d.acked, d.acked+1)

	n := d.acked
	for i := max(0, d.acked-1); i < min(d.acked+1, scriptWrites); i++ { // the worker starts a little earlier
		mustAppend(s.t, db, "a", s.batch(i))
		n = i + 1
	}
	s.checkPowerCut(d.op+", restart, retry, power cut", d.disk, n)
	maintain(s.t, db)
	s.checkPowerCut(d.op+", restart, retry, maintenance, power cut", d.disk, n)
}

// A process is killed ahead of every single disk operation, and the one that takes over
// is killed again ahead of every operation of its start. Whatever was acknowledged by
// any of them must then survive a power cut.
func TestKilledAtEveryStepThenPowerCut(t *testing.T) {
	s := newScript(t)
	d := newDisk(t)
	var deaths []death
	ops := map[string]int{}
	s.run(d, func(op string) {
		ops[op]++
		deaths = append(deaths, death{op: fmt.Sprintf("killed before operation %d (%s)", len(deaths), op), disk: d.kill(), acked: s.acked, now: s.clock.now()})
	})
	t.Logf("%d kills: %v", len(deaths), ops)
	for _, op := range []string{"write", "sync", "sync directory", "segment renamed", "wal file removed"} {
		if ops[op] < 2 {
			t.Errorf("the script has no %q", op)
		}
	}

	const workers = 8
	for w := range workers {
		t.Run(fmt.Sprint(w), func(t *testing.T) {
			t.Parallel()
			s := newScript(t)
			for i := w; i < len(deaths); i += workers {
				first := deaths[i]
				first.disk.t = t
				var again []death
				s.recover(first, func(op string) {
					again = append(again, death{op: fmt.Sprintf("%s, killed again before %s", first.op, op), disk: first.disk.kill(), acked: first.acked, now: first.now})
				})
				for _, d := range again {
					s.recover(d, nil)
				}
			}
		})
	}
}

// Every single write and sync fails once, and also twice in a row, so that a start
// after the failure fails too. Whatever is acknowledged must survive a power cut.
func TestEveryOperationFailsThenPowerCut(t *testing.T) {
	const workers = 8
	for w := range workers {
		t.Run(fmt.Sprint(w), func(t *testing.T) {
			t.Parallel()
			failed := 0
			for i := w; ; i += workers {
				at, times := i/2, 1+i%2
				if !failOperations(t, at, times) {
					break
				}
				failed++
			}
			if failed < 5 {
				t.Errorf("only %d failures tested", failed)
			}
		})
	}
}

// failOperations runs the script with the given number of operations failing, from
// operation number at. It returns false if there are not that many.
func failOperations(t *testing.T, at, times int) bool {
	t.Helper()
	s := newScript(t)
	d := newDisk(t)
	name := fmt.Sprintf("operations %d to %d fail", at, at+times-1)
	count, left := 0, times
	d.before = func(op string) error {
		if op != "write" && op != "sync" && op != "sync directory" {
			return nil
		}
		if count++; count <= at || left == 0 {
			return nil
		}
		left--
		name += ", " + op
		if op == "write" {
			return syscall.ENOSPC
		}
		return syscall.EIO
	}

	// As storaged and what restarts it do. Failures end, so this does too.
	start := func() *DB {
		for {
			if db, err := Open(d.db(), d.options(manualOptions(s.opts))); err == nil {
				return db
			} else if left == times {
				t.Fatalf("%s: Open: %v", name, err)
			}
		}
	}
	db := start()
	checks := 0
	for i := range scriptWrites {
		s.at(i)
		for {
			_, err := db.Append(t.Context(), "a", s.batch(i))
			if err == nil {
				break
			}
			if errors.Is(err, ErrFailed) {
				_ = db.Close()
				db = start()
			}
		}
		_ = db.maintain() // it is tried again after the next write
		if left < times && checks < 2 {
			checks++
			s.checkPowerCut(name+", power cut", d, i+1)
		}
	}
	_ = db.maintain()
	s.checkPowerCut(name+", power cut at the end", d, scriptWrites)
	if segs, tmp := files(t, d.db(), segmentExt), files(t, d.db(), tmpExt); len(segs) != db.Stats().Segments || len(tmp) != 0 {
		t.Fatalf("%s: %d segments in use, but the directory has %v and %v", name, db.Stats().Segments, segs, tmp)
	}
	_ = db.Close()
	return left == 0
}

func manualOptions(o Options) Options {
	o.manual = true
	return o
}

// What Append returns nil for is durable, with its file and directories.
func TestAppendSyncsBeforeReturning(t *testing.T) {
	m := newModel(t, 1)
	db := m.open()
	key := fmt.Sprint(named("m"))
	for i := range int64(20) {
		s := Sample{m.clock.ms() + i, 1}
		mustAppend(t, db, "a", one(named("m"), s))
		m.want["a"][key] = append(m.want["a"][key], s)
		m.checkPowerCut("power cut after an acknowledgement", m.want)
	}
}

// The directories above the database may belong to someone else, or be on a read-only
// disk. That they cannot be synced must not matter then, but a disk error must.
func TestOpenBelowDirectoriesOfOthers(t *testing.T) {
	above := filepath.Join(t.TempDir(), "above")
	dir := filepath.Join(above, "metrics")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		err error
		ok  bool
	}{
		{&os.PathError{Op: "open", Path: above, Err: syscall.EACCES}, true},
		{&os.PathError{Op: "sync", Path: above, Err: syscall.EROFS}, true},
		{&os.PathError{Op: "sync", Path: above, Err: syscall.EINVAL}, true},
		{&os.PathError{Op: "sync", Path: above, Err: syscall.EIO}, false},
	} {
		for _, at := range []string{above, dir} { // dir is ours: it must always work
			db, err := Open(dir, Options{manual: true, syncDir: func(d string) error {
				if d == at {
					return c.err
				}
				return nil
			}})
			if err == nil {
				_ = db.Close()
			}
			if ok := c.ok && at == above; ok != (err == nil) || !ok && !errors.Is(err, c.err) {
				t.Errorf("%v for %s: Open: %v", c.err, at, err)
			}
		}
	}

	if err := os.Chmod(above, 0o300); err != nil { // can be passed through, not read
		t.Fatal(err)
	}
	defer os.Chmod(above, 0o700)
	db, err := Open(dir, Options{manual: true})
	if err != nil {
		t.Fatalf("Open below a directory that cannot be read: %v", err)
	}
	_ = db.Close()
}
