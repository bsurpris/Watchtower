package queue

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
)

// ticking returns a clock that moves forward a second per call, so file names
// sort in the order the files were written.
func ticking() func() time.Time {
	t := time.Unix(1_700_000_000, 0)
	return func() time.Time { t = t.Add(time.Second); return t }
}

func openSpill(t *testing.T, f *fixture, dir string, maxBytes int64) *Spill {
	t.Helper()
	s, err := OpenSpill(dir, maxBytes, f.m, nil, WithSpillClock(ticking()))
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func files(t *testing.T, dir, suffix string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), suffix) {
			out = append(out, e.Name())
		}
	}
	return out
}

func TestSpillStoreAndTakeKeepTheBatchAndItsOrder(t *testing.T) {
	f := newFixture()
	s := openSpill(t, f, t.TempDir(), 1<<20)

	in := []*Batch{batch("a", 3, 1), batch("b", 0, 4), batch("c", 5, 0)}
	for _, b := range in {
		if err := s.Store(b, SpillOverflow); err != nil {
			t.Fatal(err)
		}
	}
	if s.Len() != 3 || s.Bytes() == 0 {
		t.Fatalf("len %d bytes %d", s.Len(), s.Bytes())
	}
	if got := f.sum("agent_spilled_batches_total", map[string]string{"reason": "overflow"}); got != 3 {
		t.Errorf("spilled = %v", got)
	}

	for i, want := range in {
		got := s.Take()
		if got == nil {
			t.Fatalf("batch %d missing", i)
		}
		if !proto.Equal(got.Req, want.Req) {
			t.Errorf("batch %d changed on its way through the disk: %v != %v", i, got.Req, want.Req)
		}
		if got.Samples != want.Samples || got.Logs != want.Logs || got.Req.BatchId != want.Req.BatchId {
			t.Errorf("batch %d: counts or id differ: %+v vs %+v", i, got, want)
		}
	}
	if s.Take() != nil || s.Len() != 0 || s.Bytes() != 0 {
		t.Error("the spill should be empty")
	}
	if len(files(t, s.dir, "")) != 0 {
		t.Errorf("files left behind: %v", files(t, s.dir, ""))
	}
	if got := f.sum("agent_replayed_batches_total", nil); got != 3 {
		t.Errorf("replayed = %v", got)
	}
	if f.sum("agent_spill_batches", nil) != 0 || f.sum("agent_spill_bytes", nil) != 0 {
		t.Error("gauges should be back at zero")
	}
}

func TestSpillSurvivesARestart(t *testing.T) {
	dir := t.TempDir()
	f1 := newFixture()
	s1 := openSpill(t, f1, dir, 1<<20)
	for _, id := range []string{"1", "2", "3"} {
		if err := s1.Store(batch(id, 2, 1), SpillShutdown); err != nil {
			t.Fatal(err)
		}
	}

	// A new process: a new Spill over the same directory.
	f2 := newFixture()
	s2 := openSpill(t, f2, dir, 1<<20)
	if s2.Len() != 3 || s2.Bytes() != s1.Bytes() {
		t.Fatalf("reopened with %d batches and %d bytes, want 3 and %d", s2.Len(), s2.Bytes(), s1.Bytes())
	}
	if f2.sum("agent_spill_batches", nil) != 3 {
		t.Error("the gauge should show the batches found on disk")
	}
	for _, want := range []string{"1", "2", "3"} {
		if got := s2.Take(); got == nil || got.Req.BatchId != want {
			t.Fatalf("got %v, want batch %s", got, want)
		}
	}
}

func TestSpillDropsTheOldestToStayUnderTheCap(t *testing.T) {
	f := newFixture()
	one := batch("x", 10, 2)
	size := int64(spillHeaderLen) + int64(proto.Size(one.Req))
	s := openSpill(t, f, t.TempDir(), size*2+size/2) // room for two and a half

	for _, id := range []string{"1", "2", "3", "4"} {
		if err := s.Store(batch(id, 10, 2), SpillOverflow); err != nil {
			t.Fatal(err)
		}
	}
	if s.Len() != 2 || s.Bytes() > size*2+size/2 {
		t.Fatalf("len %d bytes %d, cap %d", s.Len(), s.Bytes(), size*2+size/2)
	}
	if got := s.Take(); got.Req.BatchId != "3" {
		t.Errorf("oldest remaining = %s, want 3: batches 1 and 2 should have been dropped", got.Req.BatchId)
	}
	// The dropped ones are counted, item for item.
	if got := f.sum("agent_dropped_batches_total", map[string]string{"reason": "spill_full"}); got != 2 {
		t.Errorf("dropped batches = %v", got)
	}
	if got := f.sum("agent_dropped_items_total", map[string]string{"kind": "sample", "reason": "spill_full"}); got != 20 {
		t.Errorf("dropped samples = %v, want 20", got)
	}
	if got := f.sum("agent_dropped_items_total", map[string]string{"kind": "log", "reason": "spill_full"}); got != 4 {
		t.Errorf("dropped logs = %v, want 4", got)
	}
}

func TestSpillRefusesABatchBiggerThanTheCapAndChangesNothing(t *testing.T) {
	f := newFixture()
	s := openSpill(t, f, t.TempDir(), 200)
	if err := s.Store(batch("small", 1, 0), SpillOverflow); err != nil {
		t.Fatal(err)
	}
	if err := s.Store(batch("huge", 500, 0), SpillOverflow); err != ErrSpillTooBig {
		t.Fatalf("err = %v, want ErrSpillTooBig", err)
	}
	if s.Len() != 1 || len(files(t, s.dir, "")) != 1 {
		t.Error("a refused batch must not evict anything or leave files behind")
	}
	if f.sum("agent_dropped_batches_total", nil) != 0 {
		t.Error("the caller counts the drop, not the spill")
	}
}

func TestSpillCleansUpInterruptedWritesAndCountsUnreadableFiles(t *testing.T) {
	dir := t.TempDir()
	f0 := newFixture()
	s0 := openSpill(t, f0, dir, 1<<20)
	if err := s0.Store(batch("good", 1, 0), SpillOverflow); err != nil {
		t.Fatal(err)
	}
	// A crash mid-write leaves a .tmp file. Garbage and truncated files can appear too.
	write := func(name, content string) {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("00000000000000000001-000001.batch.tmp", "half a write")
	write("00000000000000000002-000001.batch", "this is not a spill file at all, but it is long enough")
	write("00000000000000000003-000001.batch", "short")
	write("README.txt", "unrelated files are left alone")

	f := newFixture()
	s := openSpill(t, f, dir, 1<<20)
	if s.Len() != 1 {
		t.Errorf("len = %d, want only the good batch", s.Len())
	}
	if len(files(t, dir, ".tmp")) != 0 {
		t.Error("the interrupted write was not cleaned up")
	}
	if len(files(t, dir, "README.txt")) != 1 {
		t.Error("an unrelated file was touched")
	}
	if got := f.sum("agent_dropped_batches_total", map[string]string{"reason": "spill_corrupt"}); got != 2 {
		t.Errorf("corrupt files counted = %v, want 2", got)
	}
	if got := s.Take(); got == nil || got.Req.BatchId != "good" {
		t.Errorf("got %v", got)
	}
}

func TestSpillCountsARottedPayloadWithItsRealItemCounts(t *testing.T) {
	f := newFixture()
	dir := t.TempDir()
	s := openSpill(t, f, dir, 1<<20)
	if err := s.Store(batch("rotten", 7, 3), SpillOverflow); err != nil {
		t.Fatal(err)
	}
	if err := s.Store(batch("fine", 1, 0), SpillOverflow); err != nil {
		t.Fatal(err)
	}

	name := files(t, dir, spillExt)[0]
	data, _ := os.ReadFile(filepath.Join(dir, name))
	data[len(data)-1] ^= 0xff // one flipped bit in the payload
	if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
		t.Fatal(err)
	}

	got := s.Take()
	if got == nil || got.Req.BatchId != "fine" {
		t.Fatalf("the corrupt batch must be skipped, got %v", got)
	}
	if v := f.sum("agent_dropped_items_total", map[string]string{"kind": "sample", "reason": "spill_corrupt"}); v != 7 {
		t.Errorf("dropped samples = %v, want 7: the header carries the counts", v)
	}
	if v := f.sum("agent_dropped_items_total", map[string]string{"kind": "log", "reason": "spill_corrupt"}); v != 3 {
		t.Errorf("dropped logs = %v, want 3", v)
	}
}

func TestSpillKeepsFileOrderWhenTheClockGoesBackwards(t *testing.T) {
	f := newFixture()
	times := []time.Time{time.Unix(2_000_000_000, 0), time.Unix(1_000_000_000, 0), time.Unix(1_500_000_000, 0)}
	i := 0
	s, err := OpenSpill(t.TempDir(), 1<<20, f.m, nil, WithSpillClock(func() time.Time { t := times[i]; i++; return t }))
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"1", "2", "3"} {
		if err := s.Store(batch(id, 1, 0), SpillOverflow); err != nil {
			t.Fatal(err)
		}
	}
	for _, want := range []string{"1", "2", "3"} {
		if got := s.Take(); got == nil || got.Req.BatchId != want {
			t.Fatalf("got %v, want %s", got, want)
		}
	}
}

func TestSpillFilesAreNotReadableByOthers(t *testing.T) {
	f := newFixture()
	dir := filepath.Join(t.TempDir(), "spill")
	s := openSpill(t, f, dir, 1<<20)
	if err := s.Store(batch("a", 1, 0), SpillOverflow); err != nil {
		t.Fatal(err)
	}
	if st, _ := os.Stat(dir); st.Mode().Perm() != 0o700 {
		t.Errorf("directory mode %v, want 0700: telemetry can be sensitive", st.Mode().Perm())
	}
	if st, _ := os.Stat(filepath.Join(dir, files(t, dir, spillExt)[0])); st.Mode().Perm() != 0o600 {
		t.Errorf("file mode %v, want 0600", st.Mode().Perm())
	}
}

// ---------------------------------------------------------------- Spilled

func TestMemoryOverflowGoesToDiskInsteadOfBeingDropped(t *testing.T) {
	f := newFixture()
	sp := openSpill(t, f, t.TempDir(), 1<<20)
	q := NewSpilled(NewMemory(2, 1<<20, f.m), sp)

	for _, id := range []string{"1", "2", "3", "4", "5"} {
		q.Push(batch(id, 4, 1))
	}
	if q.Len() != 2 || q.SpillLen() != 3 {
		t.Fatalf("memory %d, disk %d; want 2 and 3", q.Len(), q.SpillLen())
	}
	if f.sum("agent_dropped_batches_total", nil) != 0 {
		t.Error("nothing should be dropped while the disk has room")
	}
	if got := f.sum("agent_spilled_batches_total", map[string]string{"reason": "overflow"}); got != 3 {
		t.Errorf("spilled = %v", got)
	}

	// Oldest first: the three on disk, then the two still in memory.
	ctx := context.Background()
	var got []string
	for i := 0; i < 5; i++ {
		b, err := q.Pop(ctx)
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, b.Req.BatchId)
	}
	if want := "1 2 3 4 5"; strings.Join(got, " ") != want {
		t.Errorf("order = %v, want %s", got, want)
	}
}

func TestOverflowIsDroppedAndCountedWhenTheDiskCannotTakeIt(t *testing.T) {
	f := newFixture()
	sp := openSpill(t, f, t.TempDir(), 50) // smaller than any batch
	q := NewSpilled(NewMemory(1, 1<<20, f.m), sp)

	q.Push(batch("1", 3, 2))
	q.Push(batch("2", 3, 2)) // evicts 1; the disk refuses it

	if got := f.sum("agent_dropped_items_total", map[string]string{"kind": "sample", "reason": "queue_full"}); got != 3 {
		t.Errorf("dropped samples = %v, want 3", got)
	}
	if got := f.sum("agent_dropped_items_total", map[string]string{"kind": "log", "reason": "queue_full"}); got != 2 {
		t.Errorf("dropped logs = %v, want 2", got)
	}
	if q.SpillLen() != 0 {
		t.Error("nothing should be on disk")
	}
}

func TestPopReplaysAnEarlierRunsBatchesThenWaitsForNewWork(t *testing.T) {
	f := newFixture()
	sp := openSpill(t, f, t.TempDir(), 1<<20)
	if err := sp.Store(batch("old", 1, 0), SpillShutdown); err != nil { // as if left by an earlier run
		t.Fatal(err)
	}
	q := NewSpilled(NewMemory(4, 1<<20, f.m), sp)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	b, err := q.Pop(ctx)
	if err != nil || b.Req.BatchId != "old" {
		t.Fatalf("got %v %v: a batch from an earlier run should be replayed", b, err)
	}

	// Now both are empty: Pop blocks until something is pushed.
	got := make(chan string, 1)
	go func() {
		b, err := q.Pop(ctx)
		if err != nil {
			got <- "error: " + err.Error()
			return
		}
		got <- b.Req.BatchId
	}()
	select {
	case id := <-got:
		t.Fatalf("Pop returned %q with nothing queued", id)
	default:
	}
	q.Push(batch("new", 1, 0))
	select {
	case id := <-got:
		if id != "new" {
			t.Errorf("got %q", id)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Pop did not wake up for a new batch")
	}
}

func popIDs(t *testing.T, q *Spilled, n int) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var got []string
	for i := 0; i < n; i++ {
		b, err := q.Pop(ctx)
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, b.Req.BatchId)
	}
	return strings.Join(got, " ")
}

func TestAfterCloseBatchesStillLeaveOldestFirst(t *testing.T) {
	f := newFixture()
	q := NewSpilled(NewMemory(1, 1<<20, f.m), openSpill(t, f, t.TempDir(), 1<<20))
	for _, id := range []string{"1", "2", "3"} {
		q.Push(batch(id, 1, 0))
	}
	q.Close()

	if got := popIDs(t, q, 3); got != "1 2 3" {
		t.Errorf("order = %s: a shutdown must not send new data ahead of the backlog", got)
	}
	if _, err := q.Pop(context.Background()); err != ErrClosed {
		t.Errorf("err = %v, want ErrClosed", err)
	}
}

func TestPopLeavesTheDiskAloneOnceTheContextHasEnded(t *testing.T) {
	f := newFixture()
	q := NewSpilled(NewMemory(1, 1<<20, f.m), openSpill(t, f, t.TempDir(), 1<<20))
	q.Push(batch("1", 1, 0))
	q.Push(batch("2", 1, 0))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if b, err := q.Pop(ctx); err != context.Canceled {
		t.Fatalf("got %v %v, want context.Canceled", b, err)
	}
	if q.SpillLen() != 1 || q.Len() != 1 {
		t.Errorf("disk %d, memory %d: nothing may be taken after the deadline", q.SpillLen(), q.Len())
	}
}

// At shutdown the batch being sent is written back after newer ones have already
// reached the disk. It must go back in front of them.
func TestABatchPutBackAtShutdownKeepsItsPlace(t *testing.T) {
	f := newFixture()
	dir := t.TempDir()
	q := NewSpilled(NewMemory(1, 1<<20, f.m), openSpill(t, f, dir, 1<<20))
	q.Push(batch("1", 1, 0))
	inFlight, err := q.Pop(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	q.Push(batch("2", 1, 0))
	q.Push(batch("3", 1, 0)) // 2 goes to disk while 1 is being sent
	q.Close()

	if err := q.Spill().Store(inFlight, SpillShutdown); err != nil {
		t.Fatal(err)
	}
	for _, b := range q.Drain() {
		if err := q.Spill().Store(b, SpillShutdown); err != nil {
			t.Fatal(err)
		}
	}

	next := NewSpilled(NewMemory(1, 1<<20, f.m), openSpill(t, f, dir, 1<<20))
	next.Push(batch("4", 1, 0))
	if got := popIDs(t, next, 4); got != "1 2 3 4" {
		t.Errorf("order after a restart = %s, want 1 2 3 4", got)
	}
}

func TestAPutBackBatchIsTheOneDroppedWhenTheDiskIsFullOfNewerOnes(t *testing.T) {
	f := newFixture()
	size := int64(spillHeaderLen) + int64(proto.Size(batch("1", 10, 0).Req))
	q := NewSpilled(NewMemory(1, 1<<20, f.m), openSpill(t, f, t.TempDir(), size))
	q.Push(batch("1", 10, 0))
	inFlight, err := q.Pop(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	q.Push(batch("2", 10, 0))
	q.Push(batch("3", 10, 0)) // 2 fills the disk

	if err := q.Spill().Store(inFlight, SpillShutdown); err != ErrSpillFull {
		t.Fatalf("err = %v, want ErrSpillFull: the oldest batch is the one to drop", err)
	}
	if got := popIDs(t, q, 2); got != "2 3" {
		t.Errorf("order = %s", got)
	}
}

func TestBatchesFromAnEarlierRunStayOldestWhenTheClockWentBackwards(t *testing.T) {
	f := newFixture()
	dir := t.TempDir()
	open := func(at time.Time) *Spill {
		s, err := OpenSpill(dir, 1<<20, f.m, nil, WithSpillClock(func() time.Time { return at }))
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	if err := open(time.Unix(2_000_000_000, 0)).Store(batch("old", 1, 0), SpillShutdown); err != nil {
		t.Fatal(err)
	}

	q := NewSpilled(NewMemory(1, 1<<20, f.m), open(time.Unix(1_000_000_000, 0)))
	q.Push(batch("new1", 1, 0))
	q.Push(batch("new2", 1, 0))
	if got := popIDs(t, q, 3); got != "old new1 new2" {
		t.Errorf("order = %s", got)
	}
}

// A batch being evicted is briefly in neither tier. Popping at that moment must
// not let a newer one past it.
func TestOrderHoldsWhilePushingAndPoppingAtOnce(t *testing.T) {
	const n = 150
	f := newFixture()
	q := NewSpilled(NewMemory(2, 1<<20, f.m), openSpill(t, f, t.TempDir(), 1<<20))

	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < n; i++ {
			q.Push(batch(fmt.Sprintf("%04d", i), 1, 0))
		}
		q.Close()
	}()
	defer func() { <-done }()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	for i := 0; i < n; i++ {
		b, err := q.Pop(ctx)
		if err != nil {
			t.Fatalf("after %d batches: %v", i, err)
		}
		if want := fmt.Sprintf("%04d", i); b.Req.BatchId != want {
			t.Fatalf("got batch %s, want %s", b.Req.BatchId, want)
		}
	}
}

func TestPopReturnsWhenTheContextEnds(t *testing.T) {
	f := newFixture()
	q := NewSpilled(NewMemory(1, 1<<20, f.m), openSpill(t, f, t.TempDir(), 1<<20))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { _, err := q.Pop(ctx); done <- err }()
	cancel()
	select {
	case err := <-done:
		if err != context.Canceled {
			t.Errorf("err = %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Pop ignored its context")
	}
}

// The same, forced: stop an eviction halfway and ask for a batch.
func TestPopWaitsForAnEvictionInProgress(t *testing.T) {
	f := newFixture()
	sp := openSpill(t, f, t.TempDir(), 1<<20)
	mem := NewMemory(1, 1<<20, f.m)
	q := NewSpilled(mem, sp)
	evicting, release := make(chan struct{}), make(chan struct{})
	mem.OnEvict(func(b *Batch) bool {
		close(evicting)
		<-release
		return sp.Store(b, SpillOverflow) == nil
	})

	q.Push(batch("1", 1, 0))
	pushed := make(chan struct{})
	go func() { defer close(pushed); q.Push(batch("2", 1, 0)) }() // evicts 1
	<-evicting

	got := make(chan string, 1)
	go func() { got <- popIDs(t, q, 1) }()
	select {
	case id := <-got:
		t.Errorf("Pop returned batch %s while an older one was on its way to disk", id)
		close(release)
	case <-time.After(200 * time.Millisecond):
		close(release)
		if id := <-got; id != "1" {
			t.Errorf("got batch %s, want 1", id)
		}
	}
	<-pushed
}
