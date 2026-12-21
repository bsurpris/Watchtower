package item

import (
	"context"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/goleak"

	"watchtower/internal/agent/metrics"
	"watchtower/internal/testutil"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m, testutil.LeakOptions()...) }

func newEmitter(buffer int) (*Emitter, chan Item, *prometheus.Registry) {
	reg := prometheus.NewRegistry()
	ch := make(chan Item, buffer)
	return NewEmitter(ch, metrics.New(reg)), ch, reg
}

func TestEmitCountsAcceptedItemsByKindAndSource(t *testing.T) {
	e, ch, reg := newEmitter(4)
	ctx := context.Background()

	if !e.Emit(ctx, "host", Sample(map[string]string{"__name__": "m"}, 1, 2)) ||
		!e.Emit(ctx, "tail", Log(map[string]string{"source": "/x"}, 1, "line")) {
		t.Fatal("Emit refused an item with room in the channel")
	}
	if len(ch) != 2 {
		t.Fatalf("%d items in the channel", len(ch))
	}
	if testutil.Sum(reg, "agent_items_collected_total", map[string]string{"kind": "sample", "source": "host"}) != 1 ||
		testutil.Sum(reg, "agent_items_collected_total", map[string]string{"kind": "log", "source": "tail"}) != 1 {
		t.Error("accepted items not counted by kind and source")
	}
}

func TestEmitTakesItemEvenIfContextJustEnded(t *testing.T) {
	e, ch, reg := newEmitter(1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	// There is room, so the item must go in rather than be randomly dropped.
	for i := 0; i < 100; i++ {
		if !e.Emit(ctx, "host", Sample(nil, 1, 1)) {
			t.Fatal("dropped an item although the channel had room")
		}
		<-ch
	}
	if testutil.Sum(reg, "agent_dropped_items_total", nil) != 0 {
		t.Error("nothing should be counted as dropped")
	}
}

func TestEmitBlocksWhenFullThenDropsAsShutdownOnCancel(t *testing.T) {
	e, ch, reg := newEmitter(1)
	e.Emit(context.Background(), "host", Sample(nil, 1, 1)) // fills the channel

	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan bool, 1)
	go func() { result <- e.Emit(ctx, "tail", Log(nil, 1, "stuck")) }()

	select {
	case <-result:
		t.Fatal("Emit returned although the channel was full and ctx still live")
	case <-time.After(50 * time.Millisecond): // bounded negative check: it must still be blocked
	}
	cancel()
	select {
	case ok := <-result:
		if ok {
			t.Error("Emit reported success for an item that was not taken")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Emit ignored cancellation")
	}

	if testutil.Sum(reg, "agent_dropped_items_total", map[string]string{"kind": "log", "reason": "shutdown"}) != 1 {
		t.Error("the item that could not be emitted must be counted as dropped")
	}
	if testutil.Sum(reg, "agent_items_collected_total", map[string]string{"kind": "log"}) != 0 {
		t.Error("an item that was not accepted must not count as collected")
	}
	if len(ch) != 1 {
		t.Error("channel contents changed")
	}
}

func TestEmitUnblocksWhenTheBatcherCatchesUp(t *testing.T) {
	e, ch, _ := newEmitter(1)
	e.Emit(context.Background(), "host", Sample(nil, 1, 1))

	result := make(chan bool, 1)
	go func() { result <- e.Emit(context.Background(), "host", Sample(nil, 2, 2)) }()
	<-ch // the batcher takes one
	select {
	case ok := <-result:
		if !ok {
			t.Error("Emit failed")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Emit stayed blocked after the channel drained")
	}
}

func TestKindString(t *testing.T) {
	if KindSample.String() != "sample" || KindLog.String() != "log" {
		t.Errorf("kinds render as %q and %q", KindSample, KindLog)
	}
}
