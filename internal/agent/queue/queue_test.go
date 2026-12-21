package queue

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/goleak"

	"watchtower/internal/agent/metrics"
	"watchtower/internal/testutil"
	telemetryv1 "watchtower/proto/telemetry/v1"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m, testutil.LeakOptions()...) }

type fixture struct {
	reg *prometheus.Registry
	m   *metrics.Metrics
}

func newFixture() *fixture {
	reg := prometheus.NewRegistry()
	return &fixture{reg: reg, m: metrics.New(reg)}
}

func (f *fixture) sum(name string, labels map[string]string) float64 {
	return testutil.Sum(f.reg, name, labels)
}

// batch makes a batch with a recognizable id and the given sample and log counts.
func batch(id string, samples, logs int) *Batch {
	req := &telemetryv1.WriteRequest{BatchId: id}
	if samples > 0 {
		s := &telemetryv1.Series{Labels: map[string]string{"__name__": "m"}}
		for i := 0; i < samples; i++ {
			s.Samples = append(s.Samples, &telemetryv1.Sample{TsMs: int64(i), Value: 1})
		}
		req.Series = []*telemetryv1.Series{s}
	}
	for i := 0; i < logs; i++ {
		req.Logs = append(req.Logs, &telemetryv1.LogLine{Line: "x"})
	}
	return NewBatch(req)
}

func ids(bs []*Batch) []string {
	var out []string
	for _, b := range bs {
		out = append(out, b.Req.BatchId)
	}
	return out
}

func TestNewBatchCountsItems(t *testing.T) {
	b := batch("a", 3, 2)
	if b.Samples != 3 || b.Logs != 2 || b.Size <= 0 {
		t.Errorf("batch = %+v", b)
	}
}

func TestFIFO(t *testing.T) {
	f := newFixture()
	q := NewMemory(10, 1<<20, f.m)
	for _, id := range []string{"1", "2", "3"} {
		q.Push(batch(id, 1, 0))
	}
	for _, want := range []string{"1", "2", "3"} {
		b, err := q.Pop(context.Background())
		if err != nil || b.Req.BatchId != want {
			t.Fatalf("Pop = %v, %v; want %s", b, err, want)
		}
	}
	if q.Len() != 0 || q.Bytes() != 0 {
		t.Errorf("len %d bytes %d after draining", q.Len(), q.Bytes())
	}
}

func TestDropsOldestWhenOverBatchCountAndCountsIt(t *testing.T) {
	f := newFixture()
	q := NewMemory(2, 1<<20, f.m)
	q.Push(batch("1", 5, 1))
	q.Push(batch("2", 1, 0))
	q.Push(batch("3", 1, 0)) // evicts 1

	if got := ids(q.Drain()); fmt.Sprint(got) != "[2 3]" {
		t.Errorf("remaining = %v, want [2 3]", got)
	}
	if f.sum("agent_dropped_batches_total", map[string]string{"reason": "queue_full"}) != 1 {
		t.Error("dropped batch not counted")
	}
	if f.sum("agent_dropped_items_total", map[string]string{"kind": "sample", "reason": "queue_full"}) != 5 ||
		f.sum("agent_dropped_items_total", map[string]string{"kind": "log", "reason": "queue_full"}) != 1 {
		t.Error("dropped items not counted by kind")
	}
}

func TestDropsOldestWhenOverByteBound(t *testing.T) {
	f := newFixture()
	one := batch("x", 10, 0)
	q := NewMemory(100, int64(one.Size)*2+1, f.m) // room for two such batches
	q.Push(batch("1", 10, 0))
	q.Push(batch("2", 10, 0))
	q.Push(batch("3", 10, 0))

	if got := ids(q.Drain()); fmt.Sprint(got) != "[2 3]" {
		t.Errorf("remaining = %v, want [2 3]", got)
	}
	if f.sum("agent_dropped_batches_total", map[string]string{"reason": "queue_full"}) != 1 {
		t.Error("byte-bound eviction not counted")
	}
}

func TestBigBatchMayEvictSeveralSmallOnes(t *testing.T) {
	f := newFixture()
	small := batch("s", 1, 0)
	big := batch("big", 40, 0)
	q := NewMemory(100, int64(big.Size)+int64(small.Size), f.m)
	q.Push(batch("1", 1, 0))
	q.Push(batch("2", 1, 0))
	q.Push(batch("3", 1, 0))
	q.Push(big)

	got := ids(q.Drain())
	if len(got) == 0 || got[len(got)-1] != "big" {
		t.Fatalf("remaining = %v, the newest batch must be kept", got)
	}
	dropped := f.sum("agent_dropped_batches_total", map[string]string{"reason": "queue_full"})
	if int(dropped)+len(got) != 4 {
		t.Errorf("dropped %v + kept %d != 4 pushed", dropped, len(got))
	}
}

func TestBatchLargerThanTheWholeByteBoundIsDroppedAndOthersKept(t *testing.T) {
	f := newFixture()
	q := NewMemory(10, 100, f.m)
	q.Push(&Batch{Req: &telemetryv1.WriteRequest{BatchId: "ok"}, Size: 50, Samples: 1})
	q.Push(&Batch{Req: &telemetryv1.WriteRequest{BatchId: "huge"}, Size: 101, Samples: 7, Logs: 2})

	if got := ids(q.Drain()); fmt.Sprint(got) != "[ok]" {
		t.Errorf("remaining = %v, the queue must not be emptied for a batch that cannot fit", got)
	}
	if f.sum("agent_dropped_items_total", map[string]string{"kind": "sample", "reason": "queue_full"}) != 7 {
		t.Error("oversized batch not counted")
	}
}

func TestGauges(t *testing.T) {
	f := newFixture()
	q := NewMemory(10, 1<<20, f.m)
	a, b := batch("a", 2, 0), batch("b", 3, 0)
	q.Push(a)
	q.Push(b)
	if f.sum("agent_queue_batches", nil) != 2 || f.sum("agent_queue_bytes", nil) != float64(a.Size+b.Size) {
		t.Errorf("gauges after push: batches %v bytes %v", f.sum("agent_queue_batches", nil), f.sum("agent_queue_bytes", nil))
	}
	if _, err := q.Pop(context.Background()); err != nil {
		t.Fatal(err)
	}
	if f.sum("agent_queue_batches", nil) != 1 || f.sum("agent_queue_bytes", nil) != float64(b.Size) {
		t.Error("gauges after pop")
	}
	q.Drain()
	if f.sum("agent_queue_batches", nil) != 0 || f.sum("agent_queue_bytes", nil) != 0 {
		t.Error("gauges after drain")
	}
}

func TestPopBlocksUntilPushOrContextEnds(t *testing.T) {
	q := NewMemory(10, 1<<20, newFixture().m)

	got := make(chan *Batch, 1)
	go func() {
		b, err := q.Pop(context.Background())
		if err != nil {
			t.Error(err)
		}
		got <- b
	}()
	q.Push(batch("late", 1, 0))
	select {
	case b := <-got:
		if b.Req.BatchId != "late" {
			t.Errorf("got %s", b.Req.BatchId)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Pop did not wake up on Push")
	}

	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() { _, err := q.Pop(ctx); errc <- err }()
	cancel()
	select {
	case err := <-errc:
		if err != context.Canceled {
			t.Errorf("err = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Pop ignored cancellation")
	}
}

func TestCloseLetsPoppersDrainThenReturnsErrClosed(t *testing.T) {
	f := newFixture()
	q := NewMemory(10, 1<<20, f.m)
	q.Push(batch("1", 1, 0))
	q.Push(batch("2", 1, 0))
	q.Close()
	q.Close() // idempotent

	for _, want := range []string{"1", "2"} {
		b, err := q.Pop(context.Background())
		if err != nil || b.Req.BatchId != want {
			t.Fatalf("Pop after Close = %v, %v; want %s", b, err, want)
		}
	}
	if _, err := q.Pop(context.Background()); err != ErrClosed {
		t.Errorf("err = %v, want ErrClosed", err)
	}

	// A push after Close is not silently lost.
	q.Push(batch("late", 4, 1))
	if f.sum("agent_dropped_items_total", map[string]string{"kind": "sample", "reason": "shutdown"}) != 4 {
		t.Error("push after close must be counted as a shutdown drop")
	}
}

func TestCloseWakesBlockedPoppers(t *testing.T) {
	q := NewMemory(10, 1<<20, newFixture().m)
	var wg sync.WaitGroup
	errs := make(chan error, 3)
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := q.Pop(context.Background())
			errs <- err
		}()
	}
	q.Close()
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != ErrClosed {
			t.Errorf("err = %v, want ErrClosed", err)
		}
	}
}

func TestEveryBatchIsPoppedExactlyOnceUnderConcurrency(t *testing.T) {
	const total = 500
	q := NewMemory(total, 1<<30, newFixture().m)

	var mu sync.Mutex
	seen := map[string]int{}
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				b, err := q.Pop(context.Background())
				if err != nil {
					return
				}
				mu.Lock()
				seen[b.Req.BatchId]++
				mu.Unlock()
			}
		}()
	}
	for i := 0; i < total; i++ {
		q.Push(batch(fmt.Sprint(i), 1, 0))
	}
	q.Close()
	wg.Wait()

	if len(seen) != total {
		t.Fatalf("popped %d distinct batches, want %d", len(seen), total)
	}
	for id, n := range seen {
		if n != 1 {
			t.Errorf("batch %s popped %d times", id, n)
		}
	}
}
