package batcher

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/goleak"

	"watchtower/internal/agent/item"
	"watchtower/internal/agent/metrics"
	"watchtower/internal/agent/queue"
	"watchtower/internal/clock"
	"watchtower/internal/testutil"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m, testutil.LeakOptions()...) }

type rig struct {
	q     *queue.Memory
	fake  *clock.Fake
	in    chan item.Item
	b     *Batcher
	done  chan struct{}
	ctx   context.Context
	stop  context.CancelFunc
	idSeq int
}

func newRig(t *testing.T, mutate func(*Config), buffer int) *rig {
	t.Helper()
	r := &rig{
		q:    queue.NewMemory(10000, 1<<30, metrics.New(prometheus.NewRegistry())),
		fake: clock.NewFake(time.Unix(1_700_000_000, 0)),
		in:   make(chan item.Item, buffer),
		done: make(chan struct{}),
	}
	cfg := Config{
		TenantID:      "acme",
		MaxItems:      1000,
		MaxBytes:      1 << 20,
		FlushInterval: time.Second,
		Queue:         r.q,
		Clock:         r.fake,
		NewID:         func() string { r.idSeq++; return fmt.Sprintf("id-%d", r.idSeq) },
	}
	if mutate != nil {
		mutate(&cfg)
	}
	r.b = New(cfg, r.in)
	r.ctx, r.stop = context.WithCancel(context.Background())
	t.Cleanup(r.stop)
	return r
}

func (r *rig) start() {
	go func() { r.b.Run(r.ctx); close(r.done) }()
}

// finish closes the input as a graceful shutdown does and waits for Run.
func (r *rig) finish(t *testing.T) []*queue.Batch {
	t.Helper()
	close(r.in)
	select {
	case <-r.done:
	case <-time.After(10 * time.Second):
		t.Fatal("batcher did not stop after its input closed")
	}
	return r.q.Drain()
}

func sample(name string, v float64, kv ...string) item.Item {
	labels := map[string]string{"__name__": name}
	for i := 0; i+1 < len(kv); i += 2 {
		labels[kv[i]] = kv[i+1]
	}
	return item.Sample(labels, 1000, v)
}

func itemsIn(b *queue.Batch) int { return b.Samples + b.Logs }

func TestSealsAtMaxItems(t *testing.T) {
	r := newRig(t, func(c *Config) { c.MaxItems = 3 }, 16)
	for i := 0; i < 7; i++ {
		r.in <- sample("m", float64(i))
	}
	r.start()
	got := r.finish(t)

	var sizes []int
	for _, b := range got {
		sizes = append(sizes, itemsIn(b))
	}
	if fmt.Sprint(sizes) != "[3 3 1]" {
		t.Errorf("batch sizes = %v, want [3 3 1]", sizes)
	}
}

func TestMaxItemsCountsSamplesAndLogsTogether(t *testing.T) {
	r := newRig(t, func(c *Config) { c.MaxItems = 4 }, 16)
	r.in <- sample("m", 1)
	r.in <- item.Log(map[string]string{"source": "/x"}, 1, "a")
	r.in <- sample("m", 2)
	r.in <- item.Log(map[string]string{"source": "/x"}, 2, "b")
	r.in <- sample("m", 3)
	r.start()
	got := r.finish(t)

	if len(got) != 2 || itemsIn(got[0]) != 4 || itemsIn(got[1]) != 1 {
		t.Fatalf("batches = %d, want sizes 4 and 1", len(got))
	}
	if got[0].Samples != 2 || got[0].Logs != 2 || len(got[0].Req.Logs) != 2 {
		t.Errorf("first batch = %d samples, %d logs", got[0].Samples, got[0].Logs)
	}
}

func TestSealsOnEstimatedBytes(t *testing.T) {
	const maxBytes = 4000
	r := newRig(t, func(c *Config) { c.MaxBytes = maxBytes }, 1024)
	for i := 0; i < 600; i++ {
		r.in <- sample("cpu_usage", float64(i), "host", "web-1")
	}
	r.start()
	got := r.finish(t)

	if len(got) < 3 {
		t.Fatalf("only %d batches; byte limit had no effect", len(got))
	}
	for i, b := range got[:len(got)-1] {
		// The real size lands close to the limit and, because the estimate runs a
		// little high, normally under it.
		if b.Size > maxBytes+200 || b.Size < maxBytes/2 {
			t.Errorf("batch %d is %d bytes for a %d byte limit", i, b.Size, maxBytes)
		}
	}
}

func TestSealsOnTickerButNeverEmpty(t *testing.T) {
	r := newRig(t, nil, 0) // unbuffered: a send returns once the batcher has taken the item
	r.start()
	testutil.Eventually(t, 5*time.Second, func() bool { return r.fake.Waiters() == 1 }, "batcher should be waiting on its ticker")

	r.fake.Advance(3 * time.Second) // idle ticks: there is nothing to seal
	r.in <- sample("m", 1)
	r.in <- sample("m", 2)
	r.fake.Advance(time.Second)

	// MaxItems is far away and the input is still open, so only a tick can have
	// sealed this. (A stale tick may land between the two items, which is why the
	// split is not asserted: select picks among ready cases at random.)
	testutil.Eventually(t, 5*time.Second, func() bool { return r.q.Len() >= 1 }, "a tick should seal the partial batch")
	got := r.finish(t)

	total := 0
	for i, b := range got {
		if itemsIn(b) == 0 {
			t.Errorf("batch %d is empty; idle ticks must not emit empty batches", i)
		}
		total += itemsIn(b)
	}
	if total != 2 {
		t.Errorf("%d items across %d batches, want 2", total, len(got))
	}
}

func TestGroupsSamplesIntoSeriesByLabelSet(t *testing.T) {
	r := newRig(t, nil, 16)
	r.in <- sample("m", 1, "host", "a", "dc", "x")
	r.in <- sample("m", 2, "dc", "x", "host", "a") // same labels, built in another order
	r.in <- sample("m", 3, "host", "b", "dc", "x")
	r.in <- sample("n", 4, "host", "a", "dc", "x") // different name
	r.in <- sample("m", 5, "host", "a", "dc", "x")
	r.start()
	got := r.finish(t)

	if len(got) != 1 {
		t.Fatalf("%d batches", len(got))
	}
	counts := map[string]int{}
	for _, s := range got[0].Req.Series {
		counts[s.Labels["__name__"]+"/"+s.Labels["host"]] += len(s.Samples)
	}
	want := map[string]int{"m/a": 3, "m/b": 1, "n/a": 1}
	if fmt.Sprint(counts) != fmt.Sprint(want) || len(got[0].Req.Series) != 3 {
		t.Errorf("series = %v (%d series), want %v", counts, len(got[0].Req.Series), want)
	}
}

func TestLogsKeepLabelsLineAndTimestamp(t *testing.T) {
	r := newRig(t, nil, 4)
	r.in <- item.Log(map[string]string{"source": "/var/log/app.log", "host": "h"}, 42, "boom")
	r.start()
	got := r.finish(t)

	l := got[0].Req.Logs[0]
	if l.Line != "boom" || l.TsMs != 42 || l.Labels["source"] != "/var/log/app.log" {
		t.Errorf("log = %v", l)
	}
}

func TestEveryBatchGetsItsOwnIDAndTheTenant(t *testing.T) {
	r := newRig(t, func(c *Config) { c.MaxItems = 1 }, 8)
	for i := 0; i < 3; i++ {
		r.in <- sample("m", float64(i))
	}
	r.start()
	got := r.finish(t)

	seen := map[string]bool{}
	for _, b := range got {
		if seen[b.Req.BatchId] {
			t.Errorf("batch_id %q reused", b.Req.BatchId)
		}
		seen[b.Req.BatchId] = true
		if b.Req.TenantId != "acme" {
			t.Errorf("tenant_id = %q", b.Req.TenantId)
		}
	}
	if len(seen) != 3 {
		t.Errorf("%d distinct ids, want 3", len(seen))
	}
}

func TestDefaultBatchIDIsAUUIDv7(t *testing.T) {
	r := newRig(t, func(c *Config) { c.NewID = nil; c.MaxItems = 1 }, 4)
	r.in <- sample("m", 1)
	r.in <- sample("m", 2)
	r.start()
	got := r.finish(t)

	if len(got) != 2 {
		t.Fatalf("%d batches", len(got))
	}
	for _, b := range got {
		id, err := uuid.Parse(b.Req.BatchId)
		if err != nil || id.Version() != 7 {
			t.Errorf("batch_id %q: version %v, err %v; want a UUIDv7", b.Req.BatchId, id.Version(), err)
		}
	}
	if got[0].Req.BatchId >= got[1].Req.BatchId {
		t.Error("UUIDv7 ids should sort by creation time")
	}
}

func TestClosedEmptyInputEmitsNothing(t *testing.T) {
	r := newRig(t, nil, 0)
	r.start()
	if got := r.finish(t); len(got) != 0 {
		t.Errorf("%d batches from no input", len(got))
	}
}

func TestContextCancelTakesWhatIsBufferedAndSeals(t *testing.T) {
	r := newRig(t, nil, 64)
	for i := 0; i < 50; i++ {
		r.in <- sample("m", float64(i))
	}
	r.stop() // the hard-stop path: ctx ends while items are still in the channel
	r.start()
	select {
	case <-r.done:
	case <-time.After(10 * time.Second):
		t.Fatal("batcher ignored cancellation")
	}

	total := 0
	for _, b := range r.q.Drain() {
		total += itemsIn(b)
	}
	if total != 50 {
		t.Errorf("%d of 50 accepted items reached the queue", total)
	}
}
