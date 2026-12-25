package tsdb

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// rawSamples counts the samples held in segments and head blocks, without the
// merging of Select, which would hide one that is stored twice.
func rawSamples(t testing.TB, db *DB) int {
	t.Helper()
	n := 0
	for _, seg := range db.segments {
		for _, e := range seg.entries {
			_, count, err := seg.chunk(e)
			if err != nil {
				t.Fatal(err)
			}
			n += count
		}
	}
	for _, b := range db.blocks {
		n += b.samples
	}
	return n
}

func (c contents) samples() int {
	n := 0
	for _, s := range c {
		n += len(s)
	}
	return n
}

// expectExactly checks one tenant's contents and that nothing is stored twice.
func expectExactly(t testing.TB, db *DB, tenant string, want contents) {
	t.Helper()
	expect(t, db, tenant, want)
	if got := rawSamples(t, db); got != want.samples() {
		t.Fatalf("%d samples stored for %d", got, want.samples())
	}
}

// A crash at any point while a window becomes a segment and the log is cut must
// lose nothing and duplicate nothing.
func TestCrashWhileClosingABlock(t *testing.T) {
	dir, clock := t.TempDir(), newClock()
	type crash struct{ point, dir string }
	var crashes []crash
	recording := false
	opts := Options{Now: clock.now, WALFileSize: 300}
	opts.hook = func(point string) {
		if recording {
			crashes = append(crashes, crash{point, snapshot(t, dir)})
		}
	}
	db := open(t, dir, opts)

	// Two windows and a late series, spread over many log files that hold samples of
	// both windows.
	want := contents{}
	add := func(labels []Label, ts int64) {
		s := Sample{ts, float64(ts)}
		mustAppend(t, db, "acme", one(labels, s))
		want[fmt.Sprint(labels)] = append(want[fmt.Sprint(labels)], s)
	}
	t0 := clock.ms()
	for i := range int64(24) {
		clock.set(start.Add(time.Duration(i) * 10 * time.Minute))
		add(named("cpu", "host", "a"), clock.ms())
		add(named("cpu", "host", "late"), t0+i)
	}
	clock.set(start.Add(5 * time.Hour))
	recording = true
	maintain(t, db)
	recording = false
	expectExactly(t, db, "acme", want)
	if st := db.Stats(); st.Segments != 2 || st.WALFiles != 0 {
		t.Fatalf("%d segments and %d log files, want 2 and 0", st.Segments, st.WALFiles)
	}

	points := map[string]int{}
	for _, c := range crashes {
		points[c.point]++
	}
	t.Logf("crash points: %v", points)
	for _, p := range []string{"segment written", "segment renamed", "segment durable", "wal file removed"} {
		if points[p] < 2 {
			t.Errorf("no crash at %q", p)
		}
	}
	for i, c := range crashes {
		name := fmt.Sprintf("crash %d, %s", i, c.point)
		db := open(t, c.dir, Options{Now: clock.now})
		if d := diff(mustQuery(t, db, "acme"), want); d != "" {
			t.Fatalf("%s: %s", name, d)
		}
		if got := rawSamples(t, db); got != want.samples() {
			t.Fatalf("%s: %d samples stored for %d", name, got, want.samples())
		}
		// The interrupted work is finished, and everything sent again is a repeat.
		clock.set(clock.now().Add(time.Hour))
		maintain(t, db)
		for labels, samples := range want {
			host := "a"
			if strings.Contains(labels, "late") {
				host = "late"
			}
			if res := mustAppend(t, db, "acme", one(named("cpu", "host", host), samples...)); res.Stored != 0 {
				t.Fatalf("%s: a repeat was stored: %+v", name, res)
			}
		}
		expectExactly(t, db, "acme", want)
		if left := append(files(t, c.dir, tmpExt), files(t, c.dir, walExt)...); len(left) != 0 {
			t.Errorf("%s: left behind %v", name, left)
		}
	}
}

// A log cut off at any byte must open, and give the writes before the cut.
func TestTornLog(t *testing.T) {
	t.Parallel()
	dir, clock := t.TempDir(), newClock()
	db := open(t, dir, Options{Now: clock.now})
	t0 := clock.ms()
	var ends []int64
	for i := range int64(6) {
		mustAppend(t, db, "acme", one(named("cpu", "i", fmt.Sprint(i%3)), Sample{t0 + i, float64(i + 1)}))
		ends = append(ends, db.Stats().WALBytes)
	}
	path := files(t, dir, walExt)[0]
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	try := func(name string, damaged []byte, whole int) {
		t.Helper()
		if err := os.WriteFile(path, damaged, 0o600); err != nil {
			t.Fatal(err)
		}
		want := contents{}
		for i := range int64(whole) {
			k := fmt.Sprint(named("cpu", "i", fmt.Sprint(i%3)))
			want[k] = append(want[k], Sample{t0 + i, float64(i + 1)})
		}
		db := open(t, dir, Options{Now: clock.now})
		defer db.Close()
		if d := diff(mustQuery(t, db, "acme"), want); d != "" {
			t.Fatalf("%s: %s", name, d)
		}
		if got := db.Stats().CorruptWALRecords; got != 0 {
			t.Fatalf("%s: a torn write was counted as corruption", name)
		}
		// Writing goes on, in a new file, and the torn part does not come back.
		mustAppend(t, db, "acme", one(named("new"), Sample{t0, 1}))
		_ = db.Close()
		want[fmt.Sprint(named("new"))] = []Sample{{t0, 1}}
		db = open(t, dir, Options{Now: clock.now})
		defer db.Close()
		expectExactly(t, db, "acme", want)
		if got := db.Stats().CorruptWALRecords; got != 0 {
			t.Fatalf("%s: the torn part is still there and counts as corruption", name)
		}
		for _, f := range files(t, dir, walExt) {
			if err := os.Remove(f); err != nil {
				t.Fatal(err)
			}
		}
	}
	_ = db.Close()
	for n := range data {
		whole := 0
		for whole < len(ends) && ends[whole] <= int64(n) {
			whole++
		}
		try(fmt.Sprintf("cut at %d", n), data[:n], whole)
		if n > walHeaderLen { // some file systems leave zeros instead
			try(fmt.Sprintf("zeros from %d", n), append(bytes.Clone(data[:n]), make([]byte, len(data)-n)...), whole)
		}
	}
}

// subset reports whether got has nothing that is not in want.
func subset(got, want contents) string {
	for k, samples := range got {
		have := map[Sample]bool{}
		for _, s := range want[k] {
			have[s] = true
		}
		for _, s := range samples {
			if !have[s] {
				return fmt.Sprintf("made-up sample %v in series %s", s, k)
			}
		}
	}
	return ""
}

// Any damaged byte in the log must be noticed, and cost only the write it is in and
// the ones that need it.
func TestCorruptLog(t *testing.T) {
	t.Parallel()
	dir, clock := t.TempDir(), newClock()
	db := open(t, dir, Options{Now: clock.now})
	t0 := clock.ms()
	want := contents{}
	const writes = 6
	for i := range int64(writes) { // each defines its own series
		labels := named("cpu", "i", fmt.Sprint(i))
		mustAppend(t, db, "acme", one(labels, Sample{t0 + i, float64(i)}))
		want[fmt.Sprint(labels)] = []Sample{{t0 + i, float64(i)}}
	}
	_ = db.Close()
	path := files(t, dir, walExt)[0]
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	last := (len(data)-walHeaderLen)/writes*(writes-1) + walHeaderLen // the writes are of equal size
	for i := range data {
		bad := bytes.Clone(data)
		bad[i] ^= 0x41
		at := t.TempDir()
		if err := os.MkdirAll(filepath.Join(at, "wal"), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(at, "wal", "00000001.wal"), bad, 0o600); err != nil {
			t.Fatal(err)
		}
		db := open(t, at, Options{Now: clock.now})
		got := mustQuery(t, db, "acme")
		if d := subset(got, want); d != "" {
			t.Fatalf("byte %d: %s", i, d)
		}
		corrupt := db.Stats().CorruptWALRecords
		switch {
		case i < walHeaderLen:
			if len(got) != 0 || corrupt != 1 || len(files(t, at, walExt+corruptExt)) != 1 {
				t.Fatalf("byte %d, in the header: %d series, %d counted", i, len(got), corrupt)
			}
		case i < last:
			if len(got) != writes-1 || corrupt != 1 {
				t.Fatalf("byte %d: %d series, %d counted, want %d and 1", i, len(got), corrupt, writes-1)
			}
			// It is kept for inspection when the log is cut.
			clock.set(start.Add(3 * time.Hour))
			maintain(t, db)
			clock.set(start)
			if len(files(t, at, walExt+corruptExt)) != 1 || len(files(t, at, walExt)) != 0 {
				t.Fatalf("byte %d: the damaged file was not set aside", i)
			}
		default: // looks just like a torn write
			if len(got) != writes-1 {
				t.Fatalf("byte %d, in the last write: %d series, want %d", i, len(got), writes-1)
			}
		}
		_ = db.Close()
	}
}

// Damage that hits the definition of a series takes later samples of it along. They
// must be missed, not given to another series.
func TestCorruptLogLosesDefinition(t *testing.T) {
	dir, clock := t.TempDir(), newClock()
	db := open(t, dir, Options{Now: clock.now})
	t0 := clock.ms()
	first := db.Stats().WALBytes
	mustAppend(t, db, "acme", one(named("a"), Sample{t0, 1}))
	first = db.Stats().WALBytes - first
	mustAppend(t, db, "acme", one(named("b"), Sample{t0, 2}))
	mustAppend(t, db, "acme", one(named("a"), Sample{t0 + 1, 3}))
	_ = db.Close()
	path := files(t, dir, walExt)[0]
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[first-1] ^= 1
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	db = open(t, dir, Options{Now: clock.now})
	expectExactly(t, db, "acme", contents{fmt.Sprint(named("b")): {{t0, 2}}})
	if got := db.Stats().CorruptWALRecords; got != 2 {
		t.Errorf("%d records counted, want 2", got)
	}
}

// A label can hold any bytes, those of a log record included. When the record it is
// in is torn, the search for intact records must not find it.
func TestRecordHiddenInALabel(t *testing.T) {
	clock := newClock()
	other := t.TempDir()
	db := open(t, other, Options{Now: clock.now})
	mustAppend(t, db, "victim", one(named("forged"), Sample{clock.ms(), 666}))
	forged, err := os.ReadFile(files(t, other, walExt)[0])
	if err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	db = open(t, dir, Options{Now: clock.now})
	mustAppend(t, db, "acme", one(named("m", "x", string(forged)), Sample{clock.ms(), 1}))
	_ = db.Close()
	path := files(t, dir, walExt)[0]
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data[:len(data)-1], 0o600); err != nil {
		t.Fatal(err)
	}
	db = open(t, dir, Options{Now: clock.now})
	if got := mustQuery(t, db, "victim"); len(got) != 0 {
		t.Errorf("a label was replayed as a write: %v", got)
	}
}

// Any damaged byte in a segment, and any missing end, must be noticed: at startup or
// by the query that reads it. It is never returned as data.
func TestCorruptSegment(t *testing.T) {
	t.Parallel()
	dir, clock := t.TempDir(), newClock()
	db := open(t, dir, Options{Now: clock.now})
	t0 := clock.ms()
	want := contents{}
	for i := range int64(3) {
		labels := named("cpu", "i", fmt.Sprint(i))
		samples := []Sample{{t0 + i, 1.5}, {t0 + 10_000, math.Pi * float64(i)}, {t0 + 20_001, 7}}
		mustAppend(t, db, "acme", one(labels, samples...))
		want[fmt.Sprint(labels)] = samples
	}
	clock.set(start.Add(3 * time.Hour))
	maintain(t, db)
	expectExactly(t, db, "acme", want)
	_ = db.Close()
	path := files(t, dir, segmentExt)[0]
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	atStart, inQuery, refused := 0, 0, 0
	try := func(name string, bad []byte) {
		t.Helper()
		at := t.TempDir()
		if err := os.MkdirAll(filepath.Join(at, "segments"), 0o700); err != nil {
			t.Fatal(err)
		}
		p := filepath.Join(at, "segments", filepath.Base(path))
		if err := os.WriteFile(p, bad, 0o600); err != nil {
			t.Fatal(err)
		}
		db, err := Open(at, Options{Now: clock.now, manual: true, syncDir: func(string) error { return nil }})
		if err != nil {
			// Only a version it does not know may stop it, and then the file stays.
			if errors.Is(err, ErrCorrupt) || !strings.Contains(err.Error(), "version") {
				t.Fatalf("%s: Open: %v", name, err)
			}
			if _, err := os.Stat(p); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			refused++
			return
		}
		defer db.Close()
		got, err := query(db, "acme", nil, never, forever)
		if d := subset(got, want); d != "" {
			t.Fatalf("%s: %s", name, d)
		}
		switch st := db.Stats(); {
		case st.CorruptSegments == 1:
			if err != nil || len(got) != 0 {
				t.Fatalf("%s: set aside, but the query gave %v, %v", name, got, err)
			}
			if _, err := os.Stat(p + corruptExt); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			atStart++
		case errors.Is(err, ErrCorrupt) && st.CorruptChunks == 1:
			inQuery++
		default:
			t.Fatalf("%s: not noticed (err %v)", name, err)
		}
	}
	for i := range data {
		bad := bytes.Clone(data)
		bad[i] ^= 0x20
		try(fmt.Sprintf("byte %d of %d", i, len(data)), bad)
	}
	for n := range data {
		try(fmt.Sprintf("cut at %d of %d", n, len(data)), data[:n])
	}
	try("a byte too many", append(bytes.Clone(data), 0))
	if atStart == 0 || inQuery == 0 || refused != 4 {
		t.Errorf("noticed %d at startup, %d in a query, %d refused; want some, some, and 4", atStart, inQuery, refused)
	}
}

// Segments outside the range of a query are not read at all: damage in one goes
// unnoticed.
func TestSelectSkipsSegments(t *testing.T) {
	dir, clock := t.TempDir(), newClock()
	db := open(t, dir, Options{Now: clock.now})
	cpu, t0 := named("cpu"), clock.ms()
	for i := range int64(3) {
		clock.set(start.Add(time.Duration(i) * 2 * time.Hour))
		mustAppend(t, db, "acme", one(cpu, Sample{clock.ms(), float64(i)}))
	}
	clock.set(start.Add(10 * time.Hour))
	maintain(t, db)
	paths := files(t, dir, segmentExt)
	if len(paths) != 3 {
		t.Fatalf("%d segments, want 3", len(paths))
	}
	f, err := os.OpenFile(paths[1], os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte{0xff, 0xff, 0xff}, segmentHeaderLen+6); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	for i, wantErr := range []bool{false, true, false} {
		from := t0 + int64(i)*windowMs
		if _, err := query(db, "acme", cpu, from, from+windowMs-1); errors.Is(err, ErrCorrupt) != wantErr {
			t.Errorf("window %d: %v", i, err)
		}
	}
}

// model is a database on a simulated disk, and what it should hold.
type model struct {
	t     *testing.T
	disk  *disk
	clock *fakeClock
	rng   *rand.Rand
	opts  Options             // without the disk's part
	want  map[string]contents // by tenant
}

func newModel(t *testing.T, seed uint64) *model {
	m := &model{t: t, disk: newDisk(t), clock: newClock(), rng: rand.New(rand.NewPCG(seed, 1)),
		want: map[string]contents{"a": {}, "b": {}}}
	m.opts = Options{Now: m.clock.now, WALFileSize: 2 << 10}
	if seed%2 == 0 { // series collide all the time
		m.opts.hash = func(tenant string, labels []Label) uint64 { return seriesHash(tenant, labels) % 3 }
	}
	return m
}

func (m *model) open() *DB {
	m.t.Helper()
	return open(m.t, m.disk.db(), m.disk.options(m.opts))
}

// during calls fn ahead of the disk operations of what follows, each with a chance of
// one in n.
func (m *model) during(n int, fn func(op string)) {
	m.disk.before = func(op string) error {
		if m.rng.IntN(n) == 0 {
			fn(op)
		}
		return nil
	}
}

func clone(c contents) contents {
	out := contents{}
	for k, v := range c {
		out[k] = v[:len(v):len(v)]
	}
	return out
}

// check opens the database on a disk and compares it with the acceptable states.
func (m *model) check(what string, d *disk, acceptable ...map[string]contents) {
	m.t.Helper()
	db := open(m.t, d.db(), d.options(m.opts))
	defer db.Close()
	var problems []string
	for _, want := range acceptable {
		problem, total := "", 0
		for tenant, c := range want {
			if d := diff(mustQuery(m.t, db, tenant), c); d != "" {
				problem = "tenant " + tenant + ": " + d
			}
			total += c.samples()
		}
		if got := rawSamples(m.t, db); problem == "" && got != total {
			problem = fmt.Sprintf("%d samples stored for %d", got, total)
		}
		if problem == "" {
			return
		}
		problems = append(problems, problem)
	}
	m.t.Fatalf("%s: %s", what, strings.Join(problems, "\nor "))
}

// checkPowerCut checks everything a power cut now can leave.
func (m *model) checkPowerCut(what string, acceptable ...map[string]contents) {
	m.t.Helper()
	for _, d := range m.disk.powerCuts() {
		m.check(what, d, acceptable...)
	}
}

// Random writes with repeats and late data, clock steps, maintenance, restarts, kills
// and power cuts ahead of any disk operation, compared with a plain map.
func TestRandomOperations(t *testing.T) {
	for seed := range uint64(12) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			m := newModel(t, seed)
			db := m.open()
			cuts, kills := 0, 0

			// swap goes on with the disk another process would find, and cuts the power
			// while that process starts, too.
			swap := func(d *disk, acceptable ...map[string]contents) {
				_ = db.Close()
				m.disk = d
				m.during(12, func(op string) {
					cuts++
					m.checkPowerCut("restart, power cut before "+op, acceptable...)
				})
				db = m.open()
			}
			for step := range 250 {
				var killed *disk
				switch p := m.rng.IntN(100); {
				case p < 75:
					tenant := []string{"a", "b"}[m.rng.IntN(2)]
					after := map[string]contents{"a": clone(m.want["a"]), "b": clone(m.want["b"])}
					batch, stored := m.randomBatch(after[tenant])
					m.during(12, func(op string) {
						if m.rng.IntN(3) == 0 {
							killed = m.disk.kill()
							return
						}
						cuts++ // the write is there or not, but not in part
						m.checkPowerCut("power cut before "+op, m.want, after)
					})
					if res := mustAppend(t, db, tenant, batch); res.Stored != stored {
						t.Fatalf("step %d: stored %+v, want %d", step, res, stored)
					}
					if killed != nil { // before it could answer, so the write is sent again
						kills++
						swap(killed, m.want, after)
						mustAppend(t, db, tenant, batch)
					}
					m.want = after
				case p < 85:
					m.clock.set(m.clock.now().Add(time.Duration(m.rng.IntN(90)) * time.Minute))
				case p < 95:
					m.during(12, func(op string) {
						if m.rng.IntN(3) == 0 {
							killed = m.disk.kill()
							return
						}
						cuts++
						m.checkPowerCut("power cut before "+op, m.want)
					})
					maintain(t, db)
					if killed != nil {
						kills++
						swap(killed, m.want)
					}
				case p < 98:
					swap(m.disk, m.want)
				default:
					cuts++
					left := m.disk.powerCuts()
					swap(left[m.rng.IntN(len(left))], m.want)
				}
				if killed != nil && m.rng.IntN(2) == 0 { // what was just acknowledged must hold
					cuts++
					m.checkPowerCut("power cut after a kill", m.want)
				}
				if step%10 == 0 {
					for tenant, want := range m.want {
						if d := diff(mustQuery(t, db, tenant), want); d != "" {
							t.Fatalf("step %d, tenant %s: %s", step, tenant, d)
						}
					}
				}
			}
			_ = db.Close()
			m.check("at the end", m.disk, m.want)
			t.Logf("%d samples, %d power cuts, %d kills, %d segments", m.want["a"].samples()+m.want["b"].samples(), cuts, kills,
				len(files(t, m.disk.db(), segmentExt)))
		})
	}
}

// randomBatch makes up a write, adds to have what of it should be stored, and returns
// how many samples that is.
func (m *model) randomBatch(have contents) (batch []Series, stored int64) {
	for range 1 + m.rng.IntN(6) {
		labels := named("m", "s", fmt.Sprint(m.rng.IntN(10)))
		key := fmt.Sprint(labels)
		old := have[key]
		// Up to five hours behind the clock, unless the series is further on.
		ts := m.clock.ms() - m.rng.Int64N(5*60*minute)
		if n := len(old); n > 0 && m.rng.IntN(4) > 0 {
			ts = old[n-1].T + m.rng.Int64N(3*minute) - minute/2
		}
		var samples []Sample
		for range 1 + m.rng.IntN(5) {
			s := Sample{ts, float64(m.rng.IntN(1000)) / 8}
			samples = append(samples, s)
			if n := len(old); (n == 0 || s.T > old[n-1].T) && s.T <= m.clock.ms()+24*60*minute {
				old = append(old, s)
				stored++
			}
			ts += m.rng.Int64N(20 * minute)
		}
		if len(old) > 0 {
			have[key] = old
		}
		batch = append(batch, Series{labels, samples})
	}
	return batch, stored
}
