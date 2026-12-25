package tsdb

import (
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestSeriesHash(t *testing.T) {
	seen := map[uint64]string{}
	for _, c := range []struct {
		tenant string
		labels []Label
	}{
		{"a", named("m")},
		{"b", named("m")},
		{"a", named("m", "x", "yz")},
		{"a", named("m", "xy", "z")}, // the same bytes, cut differently
		{"a", named("m", "x", "y", "z", "w")},
		{"a__name__", []Label{{"m", ""}}},
	} {
		h := seriesHash(c.tenant, c.labels)
		if other, ok := seen[h]; ok {
			t.Errorf("%s%v hashes like %s", c.tenant, c.labels, other)
		}
		seen[h] = fmt.Sprint(c.tenant, c.labels)
	}
	// It is on disk, so it must never change.
	if got := seriesHash("acme", named("cpu", "host", "a")); got != 0xe78aa890eaa0127 {
		t.Errorf("the hash changed: %#x", got)
	}
}

func TestSeriesTableCollisions(t *testing.T) {
	st := newSeriesTable(func(string, []Label) uint64 { return 7 })
	add := func(name string) *memSeries {
		s, h := st.find("a", named(name))
		if s != nil {
			t.Fatalf("%s is already there", name)
		}
		return st.add(h, "a", named(name))
	}
	x, y, z := add("x"), add("y"), add("z")
	if x.id != 7 || y.id != 8 || z.id != 9 {
		t.Fatalf("ids %d, %d, %d", x.id, y.id, z.id)
	}
	// Whatever is removed, the others keep their identity and IDs stay unique.
	st.remove(x)
	if s, _ := st.find("a", named("x")); s != nil {
		t.Error("x is still found")
	}
	w := add("w")
	st.remove(y)
	for name, want := range map[string]*memSeries{"z": z, "w": w, "y": nil} {
		if s, _ := st.find("a", named(name)); s != want {
			t.Errorf("%s: found %v, want %v", name, s, want)
		}
	}
	if s, _ := st.find("b", named("z")); s != nil {
		t.Error("another tenant's series was found")
	}
	st.remove(z)
	st.remove(w)
	if len(st.byID)+len(st.collided) != 0 {
		t.Errorf("left over: %v, %v", st.byID, st.collided)
	}
}

// The index against a linear scan, with series coming and going.
func TestIndexLookup(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	x := indexes{}
	var live []*memSeries
	nextID := rng.Perm(5000)
	for round := range 30 {
		var fresh []*memSeries
		for range rng.IntN(120) {
			s := &memSeries{id: uint64(nextID[0]), tenant: fmt.Sprint(rng.IntN(2)),
				labels: []Label{{"a", fmt.Sprint(rng.IntN(2))}, {"b", fmt.Sprint(rng.IntN(10))}, {"c", fmt.Sprint(rng.IntN(100))}}}
			nextID = nextID[1:]
			fresh = append(fresh, s)
		}
		x.add(fresh)
		live = append(live, fresh...)
		if round%3 == 2 {
			rng.Shuffle(len(live), func(i, j int) { live[i], live[j] = live[j], live[i] })
			n := rng.IntN(len(live))
			x.remove(live[:n])
			live = live[n:]
		}
		for range 40 {
			tenant := fmt.Sprint(rng.IntN(3)) // the third has no series
			var match []Label
			for i, n := range []int{2, 10, 100} {
				if rng.IntN(2) == 0 {
					match = append(match, Label{string(rune('a' + i)), fmt.Sprint(rng.IntN(n + 1))})
				}
			}
			var want []uint64
			for _, s := range live {
				if s.tenant == tenant && !slices.ContainsFunc(match, func(l Label) bool { return !slices.Contains(s.labels, l) }) {
					want = append(want, s.id)
				}
			}
			slices.Sort(want)
			if got := x.lookup(tenant, match); !slices.Equal(got, want) {
				t.Fatalf("tenant %s, %v: got %v, want %v", tenant, match, got, want)
			}
		}
	}
	x.remove(live)
	if len(x) != 0 {
		t.Errorf("the index of no series still has %d tenants", len(x))
	}
}

func FuzzIntersect(f *testing.F) {
	f.Add([]byte{1, 2, 3}, []byte{2, 3, 200})
	f.Fuzz(func(t *testing.T, a, b []byte) {
		list := func(in []byte) []uint64 {
			out := make([]uint64, len(in))
			for i, v := range in {
				out[i] = uint64(v)
			}
			slices.Sort(out)
			return slices.Compact(out)
		}
		x, y := list(a), list(b)
		var want []uint64
		for _, v := range x {
			if slices.Contains(y, v) {
				want = append(want, v)
			}
		}
		if got := intersect(slices.Clone(x), y); !slices.Equal(got, want) {
			t.Fatalf("intersect(%v, %v) = %v, want %v", x, y, got, want)
		}
	})
}

// Any payload must decode or be refused, without a panic or a huge allocation.
func FuzzRecordDecode(f *testing.F) {
	r := newRecord(1000)
	r.series(0, "acme", named("cpu", "host", "a"))
	r.samples(0, []Sample{{1000, 1}, {2000, 2}})
	f.Add(r.b)
	f.Fuzz(func(t *testing.T, b []byte) {
		_ = decodeRecord(b, func(uint64, string, []Label) {}, func(uint64, []Sample) {})
	})
}

func FuzzRecordRoundTrip(f *testing.F) {
	f.Add(int64(1000), "acme", "cpu", []byte{1, 2, 3, 4, 5, 6, 7, 8, 9})
	f.Fuzz(func(t *testing.T, base int64, tenant, value string, in []byte) {
		samples := samplesFrom(in)
		r := newRecord(base)
		r.series(3, tenant, named("m", "l", value))
		r.samples(3, samples)
		calls := 0
		err := decodeRecord(r.b, func(ref uint64, tn string, labels []Label) {
			calls++
			if ref != 3 || tn != tenant || !slices.Equal(labels, named("m", "l", value)) {
				t.Errorf("series %d %q %v", ref, tn, labels)
			}
		}, func(ref uint64, got []Sample) {
			calls++
			if ref != 3 || !sameSamples(got, samples) {
				t.Errorf("samples %v, want %v", got, samples)
			}
		})
		if err != nil || calls != 2 {
			t.Errorf("%d entries, %v", calls, err)
		}
	})
}

// Whatever the files contain, Open and Select must end in data or an error.
func FuzzFiles(f *testing.F) {
	dir, clock := f.TempDir(), newClock()
	db := open(f, dir, Options{Now: clock.now})
	mustAppend(f, db, "acme", one(named("cpu"), Sample{clock.ms(), 1}, Sample{clock.ms() + 1, 2}))
	wal, err := os.ReadFile(files(f, dir, walExt)[0])
	if err != nil {
		f.Fatal(err)
	}
	clock.set(start.Add(3 * 3600e9))
	maintain(f, db)
	seg, err := os.ReadFile(files(f, dir, segmentExt)[0])
	if err != nil {
		f.Fatal(err)
	}
	f.Add(wal, seg)
	f.Fuzz(func(t *testing.T, wal, seg []byte) {
		dir := t.TempDir()
		for name, b := range map[string][]byte{"wal/00000001.wal": wal, "segments/00000001.seg": seg} {
			p := filepath.Join(dir, name)
			if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(p, b, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		db, err := Open(dir, Options{Now: clock.now, manual: true, syncDir: func(string) error { return nil }})
		if err != nil {
			return
		}
		defer db.Close()
		_, _ = query(db, "acme", nil, never, forever)
		// The checksums stop the fuzzer above, so go behind them too.
		if entries, err := parseIndex(seg, 1<<20); err == nil && len(entries) != len(seg)/indexEntryLen {
			t.Errorf("%d entries", len(entries))
		}
		_, _ = parseSeries(CompressBlock(nil, wal), 1)
	})
}
