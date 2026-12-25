package tsdb

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"
)

// start is where test clocks begin: the start of a window, so tests can say "one
// hour into the block". windowMs is the length of one.
var start = time.UnixMilli(1_766_620_800_000)

const (
	minute   = int64(60_000)
	windowMs = 120 * minute
)

// fakeClock is a clock tests move by hand.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newClock() *fakeClock { return &fakeClock{t: start} }

func (c *fakeClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) set(t time.Time) {
	c.mu.Lock()
	c.t = t
	c.mu.Unlock()
}

func (c *fakeClock) ms() int64 { return c.now().UnixMilli() }

// open opens a DB without background maintenance. Syncing for real would only make
// the tests slow: a killed process loses nothing it wrote, and the tests that are
// about syncing install their own.
func open(t testing.TB, dir string, o Options) *DB {
	t.Helper()
	o.manual = true
	if o.sync == nil {
		o.sync = func(*os.File) error { return nil }
	}
	if o.syncDir == nil {
		o.syncDir = func(string) error { return nil }
	}
	db, err := Open(dir, o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func named(name string, pairs ...string) []Label {
	labels := []Label{{MetricName, name}}
	for i := 0; i < len(pairs); i += 2 {
		labels = append(labels, Label{pairs[i], pairs[i+1]})
	}
	return labels
}

// one is a write of one series.
func one(labels []Label, samples ...Sample) []Series {
	return []Series{{Labels: labels, Samples: samples}}
}

func mustAppend(t testing.TB, db *DB, tenant string, series []Series) Appended {
	t.Helper()
	res, err := db.Append(context.Background(), tenant, series)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

// contents is what a tenant has, by the text of the labels.
type contents map[string][]Sample

func query(db *DB, tenant string, labels []Label, from, to int64) (contents, error) {
	got := contents{}
	err := db.Select(context.Background(), tenant, labels, from, to, func(s Series) error {
		key := fmt.Sprint(s.Labels)
		if _, twice := got[key]; twice {
			return fmt.Errorf("series %s returned twice", key)
		}
		got[key] = s.Samples
		return nil
	})
	return got, err
}

const never, forever = noTime, int64(1<<63 - 1)

func mustQuery(t testing.TB, db *DB, tenant string, labels ...Label) contents {
	t.Helper()
	got, err := query(db, tenant, labels, never, forever)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// diff describes the first difference between two results, or returns "".
func diff(got, want contents) string {
	for k, w := range want {
		if g := got[k]; !sameSamples(g, w) {
			return fmt.Sprintf("series %s:\n got %d samples %v\nwant %d samples %v", k, len(g), g, len(w), w)
		}
	}
	for k := range got {
		if _, ok := want[k]; !ok {
			return fmt.Sprintf("unexpected series %s", k)
		}
	}
	return ""
}

func expect(t testing.TB, db *DB, tenant string, want contents) {
	t.Helper()
	if d := diff(mustQuery(t, db, tenant), want); d != "" {
		t.Fatal(d)
	}
}

// snapshot copies a data directory as it is now: what a new process would find if
// this one were killed here.
func snapshot(t testing.TB, dir string) string {
	t.Helper()
	to := t.TempDir()
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		if d.IsDir() {
			return os.MkdirAll(filepath.Join(to, rel), 0o700)
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(to, rel), b, 0o600)
	})
	if err != nil {
		t.Fatal(err)
	}
	return to
}

func files(t testing.TB, dir, ext string) []string {
	t.Helper()
	found, err := filepath.Glob(filepath.Join(dir, "*", "*"+ext))
	if err != nil {
		t.Fatal(err)
	}
	return found
}

func maintain(t testing.TB, db *DB) {
	t.Helper()
	if err := db.maintain(); err != nil {
		t.Fatal(err)
	}
}

func TestAppendSelectRestart(t *testing.T) {
	dir, clock := t.TempDir(), newClock()
	db := open(t, dir, Options{Now: clock.now})
	cpu, mem := named("cpu", "host", "a"), named("mem", "host", "a")
	t0 := clock.ms()

	mustAppend(t, db, "acme", one(cpu, Sample{t0, 1}, Sample{t0 + 10, 2}))
	mustAppend(t, db, "acme", one(mem, Sample{t0 + 5, 7}))
	want := contents{
		fmt.Sprint(cpu): {{t0, 1}, {t0 + 10, 2}},
		fmt.Sprint(mem): {{t0 + 5, 7}},
	}
	expect(t, db, "acme", want)

	// Killed: nothing was closed or flushed.
	db = open(t, snapshot(t, dir), Options{Now: clock.now})
	expect(t, db, "acme", want)

	// lastTs survived.
	res := mustAppend(t, db, "acme", one(cpu, Sample{t0 + 9, 9}, Sample{t0 + 10, 9}, Sample{t0 + 11, 3}))
	if res.Stored != 1 || res.NotNewer != 2 {
		t.Errorf("after a restart: %+v, want 1 stored and 2 not newer", res)
	}

	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Append(context.Background(), "acme", one(cpu, Sample{t0 + 12, 1})); !errors.Is(err, ErrClosed) {
		t.Errorf("Append after Close: %v", err)
	}
	if _, err := query(db, "acme", nil, never, forever); !errors.Is(err, ErrClosed) {
		t.Errorf("Select after Close: %v", err)
	}
}

func TestSamplesThatCannotBeStored(t *testing.T) {
	clock := newClock()
	db := open(t, t.TempDir(), Options{Now: clock.now, Retention: 24 * time.Hour})
	t0 := clock.ms()
	cpu := named("cpu")

	res := mustAppend(t, db, "acme", []Series{
		{cpu, []Sample{{t0 - 25*60*minute, 1}, {t0, 2}, {t0, 3}, {t0 - 1, 4}, {t0 + 25*60*minute, 5}, {t0 + 1, 6}}},
		{[]Label{{"host", "a"}}, []Sample{{t0, 1}}},                      // no name
		{named("m", "a", "1", "a", "2"), []Sample{{t0, 1}, {t0 + 1, 1}}}, // a label twice
		{named("m", "a", ""), []Sample{{t0, 1}}},                         // no value
		{named("m", "", "a"), []Sample{{t0, 1}}},                         // no label name
		{named("ok", "z", "1", "b", "2"), []Sample{{t0, 8}}},             // unsorted is fine
	})
	invalid := res.InvalidErr
	res.InvalidErr = nil
	if want := (Appended{Stored: 3, NotNewer: 2, TooOld: 1, TooNew: 1, Invalid: 5}); res != want || invalid == nil {
		t.Errorf("result %+v (%v), want %+v", res, invalid, want)
	}
	if got := db.Stats().Appended; got != res {
		t.Errorf("stats %+v, want %+v", got, res)
	}
	expect(t, db, "acme", contents{
		fmt.Sprint(cpu): {{t0, 2}, {t0 + 1, 6}},
		fmt.Sprint([]Label{{MetricName, "ok"}, {"b", "2"}, {"z", "1"}}): {{t0, 8}},
	})

	// A series that never stored anything must not take up memory.
	mustAppend(t, db, "acme", one(named("old"), Sample{t0 - 25*60*minute, 1}))
	if got := db.Stats().Series; got != 2 {
		t.Errorf("%d series, want 2", got)
	}
	if _, err := db.Append(context.Background(), "", one(cpu, Sample{t0, 1})); !errors.Is(err, ErrNoTenant) {
		t.Errorf("no tenant: %v", err)
	}
}

func TestTenantsAreIsolated(t *testing.T) {
	dir, clock := t.TempDir(), newClock()
	db := open(t, dir, Options{Now: clock.now})
	cpu, t0 := named("cpu"), clock.ms()
	check := func(when string) {
		t.Helper()
		for tenant, v := range map[string]float64{"a": 1, "b": 2} {
			for _, labels := range [][]Label{nil, cpu} {
				if d := diff(mustQuery(t, db, tenant, labels...), contents{fmt.Sprint(cpu): {{t0, v}}}); d != "" {
					t.Errorf("%s, tenant %s: %s", when, tenant, d)
				}
			}
		}
		if got := mustQuery(t, db, "c"); len(got) != 0 {
			t.Errorf("%s, an unknown tenant got %v", when, got)
		}
	}
	mustAppend(t, db, "a", one(cpu, Sample{t0, 1}))
	mustAppend(t, db, "b", one(cpu, Sample{t0, 2})) // not a repeat of a's
	check("in the head")
	clock.set(start.Add(3 * time.Hour))
	maintain(t, db)
	if db.Stats().Segments != 1 {
		t.Fatal("no segment was written")
	}
	check("in a segment")
	db = open(t, snapshot(t, dir), Options{Now: clock.now})
	check("after a restart")
}

// Blocks close, late samples reopen windows, and queries merge it all.
func TestSelectMergesHeadAndSegments(t *testing.T) {
	dir, clock := t.TempDir(), newClock()
	db := open(t, dir, Options{Now: clock.now})
	cpu, late := named("cpu", "host", "a"), named("cpu", "host", "late")
	t0 := clock.ms()
	want := contents{}
	add := func(labels []Label, ts int64) {
		t.Helper()
		s := Sample{ts, float64(ts % 1000)}
		if res := mustAppend(t, db, "acme", one(labels, s)); res.Stored != 1 {
			t.Fatalf("sample at %d: %+v", ts-t0, res)
		}
		want[fmt.Sprint(labels)] = append(want[fmt.Sprint(labels)], s)
	}

	add(late, t0+1)
	for i := range int64(5 * 12) { // five windows, a sample every ten minutes
		clock.set(start.Add(time.Duration(i) * 10 * time.Minute))
		add(cpu, clock.ms())
		maintain(t, db)
	}
	if st := db.Stats(); st.Segments != 4 || st.HeadBlocks != 1 {
		t.Fatalf("%d segments and %d head blocks, want 4 and 1", st.Segments, st.HeadBlocks)
	}
	expect(t, db, "acme", want)

	// A series that lagged behind writes to windows that are already segments.
	add(late, t0+2)
	add(late, t0+windowMs+5)
	if st := db.Stats(); st.HeadBlocks != 3 {
		t.Fatalf("%d head blocks, want 3", st.HeadBlocks)
	}
	expect(t, db, "acme", want)
	clock.set(clock.now().Add(6 * time.Minute))
	maintain(t, db)
	if st := db.Stats(); st.Segments != 6 || st.HeadBlocks != 1 {
		t.Fatalf("%d segments and %d head blocks, want 6 and 1", st.Segments, st.HeadBlocks)
	}
	expect(t, db, "acme", want)
	db = open(t, snapshot(t, dir), Options{Now: clock.now})
	expect(t, db, "acme", want)

	// Ranges include both ends and cut across segments and the head.
	all := want[fmt.Sprint(cpu)]
	for from := 0; from < len(all); from += 7 {
		for to := from; to < len(all); to += 5 {
			got, err := query(db, "acme", cpu, all[from].T, all[to].T)
			if err != nil {
				t.Fatal(err)
			}
			if d := diff(got, contents{fmt.Sprint(cpu): all[from : to+1]}); d != "" {
				t.Fatalf("samples %d to %d: %s", from, to, d)
			}
		}
	}
	if got, err := query(db, "acme", nil, t0+3, t0+4); err != nil || len(got) != 0 {
		t.Errorf("a range without samples gave %v, %v", got, err)
	}
}

// A window that keeps getting a sample now and then must close all the same.
func TestTrickleDoesNotKeepAWindowOpen(t *testing.T) {
	clock := newClock()
	db := open(t, t.TempDir(), Options{Now: clock.now})
	t0 := clock.ms()
	for i := range int64(5 * 60) { // one a minute for five hours, all in the first window
		clock.set(start.Add(time.Duration(i) * time.Minute))
		mustAppend(t, db, "acme", one(named("slow"), Sample{t0 + i, 1}))
		maintain(t, db)
	}
	if st := db.Stats(); st.Segments == 0 || st.WALFiles > 2 {
		t.Errorf("%d segments, %d log files", st.Segments, st.WALFiles)
	}
	if got := mustQuery(t, db, "acme")[fmt.Sprint(named("slow"))]; len(got) != 5*60 {
		t.Errorf("%d samples, want 300", len(got))
	}
}

func TestRetention(t *testing.T) {
	dir, clock := t.TempDir(), newClock()
	opts := Options{Now: clock.now, Retention: 24 * time.Hour}
	db := open(t, dir, opts)
	t0 := clock.ms()
	old, kept := named("old", "x", "1"), named("kept", "x", "1")
	mustAppend(t, db, "acme", one(old, Sample{t0, 1}))
	mustAppend(t, db, "other", one(old, Sample{t0, 1}))
	mustAppend(t, db, "acme", one(kept, Sample{t0, 1}))
	clock.set(start.Add(4 * time.Hour))
	mustAppend(t, db, "acme", one(kept, Sample{clock.ms(), 2}))
	maintain(t, db)
	if got := db.Stats().Segments; got != 1 {
		t.Fatalf("%d segments, want 1", got)
	}

	// A query that is under way keeps reading a segment that is deleted under it.
	n := 0
	err := db.Select(context.Background(), "acme", nil, never, forever, func(s Series) error {
		if n++; n == 1 {
			clock.set(start.Add(25 * time.Hour))
			maintain(t, db)
			if got := files(t, dir, segmentExt); len(got) != 1 {
				t.Errorf("segments left: %v, want the newer one", got)
			}
		}
		return nil
	})
	if err != nil || n != 2 {
		t.Errorf("query during a deletion: %d series, %v", n, err)
	}

	want := contents{fmt.Sprint(kept): {{t0 + 2*windowMs, 2}}}
	expect(t, db, "acme", want)
	expect(t, db, "other", contents{})
	if got := db.Stats().Series; got != 1 {
		t.Errorf("%d series left, want 1", got)
	}
	// The repeat of a deleted sample must not come back, though its lastTs is gone.
	if res := mustAppend(t, db, "acme", one(old, Sample{t0, 1})); res.TooOld != 1 {
		t.Errorf("repeat of an expired sample: %+v", res)
	}
	db = open(t, snapshot(t, dir), opts)
	expect(t, db, "acme", want)

	// The series can come back.
	mustAppend(t, db, "acme", one(old, Sample{clock.ms(), 5}))
	want[fmt.Sprint(old)] = []Sample{{clock.ms(), 5}}
	expect(t, db, "acme", want)
}

// failingFS makes writes and syncs fail on demand.
type failingFS struct{ write, sync error }

func (f *failingFS) options(o Options) Options {
	o.write = func(file *os.File, b []byte) (int, error) {
		if f.write != nil {
			n, _ := file.Write(b[:len(b)/2]) // a full disk takes part of it
			return n, f.write
		}
		return file.Write(b)
	}
	o.sync = func(*os.File) error { return f.sync }
	return o
}

// A write that fails must be an error, must leave nothing behind that makes the
// retry look like a repeat, and must not stop later writes.
func TestFullDisk(t *testing.T) {
	t.Run("in the middle of a log file", func(t *testing.T) { testFullDisk(t, 0) })
	t.Run("at the start of a log file", func(t *testing.T) { testFullDisk(t, 1) })
}

func testFullDisk(t *testing.T, walFileSize int64) {
	dir, clock, disk := t.TempDir(), newClock(), &failingFS{}
	opts := disk.options(Options{Now: clock.now, WALFileSize: walFileSize})
	db := open(t, dir, opts)
	cpu, mem, t0 := named("cpu"), named("mem"), clock.ms()
	want := contents{fmt.Sprint(cpu): {{t0, 1}}}
	mustAppend(t, db, "acme", one(cpu, Sample{t0, 1}))

	batch := []Series{{cpu, []Sample{{t0 + 1, 2}}}, {mem, []Sample{{t0, 3}}}}
	for range 3 {
		disk.write = syscall.ENOSPC
		if res, err := db.Append(context.Background(), "acme", batch); !errors.Is(err, syscall.ENOSPC) || res.Stored != 0 {
			t.Fatalf("on a full disk: %+v, %v", res, err)
		}
	}
	expect(t, db, "acme", want)
	if got := db.Stats().Series; got != 1 {
		t.Errorf("%d series, want 1", got)
	}

	disk.write = nil
	if res := mustAppend(t, db, "acme", batch); res.Stored != 2 {
		t.Fatalf("the retry: %+v, want 2 stored", res)
	}
	want = contents{fmt.Sprint(cpu): {{t0, 1}, {t0 + 1, 2}}, fmt.Sprint(mem): {{t0, 3}}}
	expect(t, db, "acme", want)
	restarted := open(t, snapshot(t, dir), Options{Now: clock.now})
	expectExactly(t, restarted, "acme", want)
	if got := restarted.Stats().CorruptWALRecords; got != 0 {
		t.Errorf("the failed write counts as %d corrupt records", got)
	}

	// A segment that cannot be written stays in memory and in the log.
	clock.set(start.Add(3 * time.Hour))
	disk.write = syscall.ENOSPC
	for range 2 {
		if err := db.maintain(); !errors.Is(err, syscall.ENOSPC) {
			t.Fatalf("maintenance on a full disk: %v", err)
		}
	}
	expect(t, db, "acme", want)
	expect(t, open(t, snapshot(t, dir), Options{Now: clock.now}), "acme", want)
	disk.write = nil
	maintain(t, db)
	if st := db.Stats(); st.Segments != 1 || st.HeadBlocks != 0 || st.WALFiles != 0 {
		t.Errorf("after the disk has room again: %+v", st)
	}
	expect(t, db, "acme", want)
	expect(t, open(t, snapshot(t, dir), Options{Now: clock.now}), "acme", want)
}

// After a failed sync nothing may be acknowledged any more, not even a repeat.
func TestFailedSync(t *testing.T) {
	dir, clock, disk := t.TempDir(), newClock(), &failingFS{}
	db := open(t, dir, disk.options(Options{Now: clock.now}))
	cpu, t0 := named("cpu"), clock.ms()
	mustAppend(t, db, "acme", one(cpu, Sample{t0, 1}))
	disk.sync = syscall.EIO
	for range 2 {
		if _, err := db.Append(context.Background(), "acme", one(cpu, Sample{t0 + 1, 2})); !errors.Is(err, ErrFailed) || !errors.Is(err, syscall.EIO) {
			t.Fatalf("Append: %v, want ErrFailed", err)
		}
		disk.sync = nil // a later sync would report success, which means nothing
	}
	want := contents{fmt.Sprint(cpu): {{t0, 1}}}
	expect(t, db, "acme", want)

	// The restart finds the unacknowledged sample, or not; here it does. Then the
	// client's retry is a repeat.
	db = open(t, snapshot(t, dir), Options{Now: clock.now})
	mustAppend(t, db, "acme", one(cpu, Sample{t0 + 1, 2}))
	expect(t, db, "acme", contents{fmt.Sprint(cpu): {{t0, 1}, {t0 + 1, 2}}})
}

func TestDirectoryIsLocked(t *testing.T) {
	dir := t.TempDir()
	db := open(t, dir, Options{})
	if other, err := Open(dir, Options{}); err == nil {
		_ = other.Close()
		t.Fatal("two databases in one directory")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	open(t, dir, Options{})
}

// Writers, repeats, queries and maintenance at once. Every sample is written twice.
func TestConcurrentUse(t *testing.T) {
	dir := t.TempDir()
	var syncs int
	var mu sync.Mutex
	opts := Options{BlockDuration: 20 * time.Millisecond, CloseDelay: time.Millisecond, WALFileSize: 4 << 10,
		sync: func(*os.File) error {
			mu.Lock()
			syncs++
			mu.Unlock()
			time.Sleep(200 * time.Microsecond) // long enough for writes to queue up
			return nil
		}}
	db := open(t, dir, opts)
	const writers, perWriter = 8, 150
	var wg sync.WaitGroup
	for w := range writers {
		wg.Go(func() {
			labels := named("m", "w", fmt.Sprint(w))
			last := int64(0)
			for i := range perWriter {
				last = max(time.Now().UnixMilli(), last+1)
				for range 2 {
					if _, err := db.Append(context.Background(), "acme", one(labels, Sample{last, float64(i)})); err != nil {
						t.Error(err)
						return
					}
				}
				got, err := query(db, "acme", labels, last, last)
				if err != nil || len(got[fmt.Sprint(labels)]) != 1 {
					t.Errorf("an acknowledged sample is not there: %v, %v", got, err)
					return
				}
			}
		})
	}
	done := make(chan struct{})
	var background sync.WaitGroup
	background.Go(func() {
		for {
			select {
			case <-done:
				return
			default:
				if err := db.maintain(); err != nil {
					t.Error(err)
				}
				time.Sleep(time.Millisecond)
			}
		}
	})
	wg.Wait()
	close(done)
	background.Wait()

	check := func(db *DB) {
		t.Helper()
		got := mustQuery(t, db, "acme")
		for w := range writers {
			samples := got[fmt.Sprint(named("m", "w", fmt.Sprint(w)))]
			if len(samples) != perWriter {
				t.Fatalf("writer %d: %d samples, want %d", w, len(samples), perWriter)
			}
			for i, s := range samples {
				if s.V != float64(i) {
					t.Fatalf("writer %d: sample %d is %v", w, i, s)
				}
			}
		}
	}
	check(db)
	check(open(t, snapshot(t, dir), Options{}))
	st := db.Stats()
	if st.Stored != writers*perWriter || st.NotNewer != writers*perWriter {
		t.Errorf("stored %d and refused %d, want %d of each", st.Stored, st.NotNewer, writers*perWriter)
	}
	if st.Segments == 0 {
		t.Error("no window closed during the test")
	}
	mu.Lock()
	defer mu.Unlock()
	t.Logf("%d stored samples, %d syncs, %d segments", st.Stored, syncs, st.Segments)
}

// The background loop does the maintenance without being asked.
func TestBackgroundMaintenance(t *testing.T) {
	db, err := Open(t.TempDir(), Options{BlockDuration: 10 * time.Millisecond, CloseDelay: time.Millisecond, MaintainEvery: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mustAppend(t, db, "acme", one(named("cpu"), Sample{time.Now().UnixMilli(), 1}))
	for deadline := time.Now().Add(10 * time.Second); db.Stats().Segments == 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the window was never written to a segment")
		}
	}
}
