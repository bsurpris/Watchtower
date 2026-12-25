package worker

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"watchtower/internal/testutil"
	metricsv1 "watchtower/proto/metrics/v1"
	storagev1 "watchtower/proto/storage/v1"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m, testutil.LeakOptions()...) }

const (
	topic = "metrics"
	group = "test-workers"
)

// store stands in for storaged, with the rule the pipeline relies on: a sample
// no newer than the last one of its series is dropped. Every record a test
// produces carries a different value, so a record that was lost, or that arrived
// after a newer one of its series, is missing from got.
type store struct {
	mu    sync.Mutex
	last  map[string]int64
	got   map[float64]bool
	calls int
}

func newStore() *store { return &store{last: map[string]int64{}, got: map[float64]bool{}} }

func (s *store) stored() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.got)
}

// client is one worker's connection to the store. It fails while down is set,
// and whenever fail says so.
type client struct {
	storagev1.StorageServiceClient // only Write is ever called

	s     *store
	down  atomic.Bool
	fail  func(call int) bool // may be nil
	tries atomic.Int64
}

func (c *client) Write(_ context.Context, in *storagev1.WriteRequest, _ ...grpc.CallOption) (*storagev1.WriteResponse, error) {
	c.tries.Add(1)
	c.s.mu.Lock()
	defer c.s.mu.Unlock()
	c.s.calls++
	if c.down.Load() || (c.fail != nil && c.fail(c.s.calls)) {
		return nil, status.Error(codes.Unavailable, "storaged is down")
	}
	tenant := in.GetBatch().GetTenantId()
	for _, series := range in.GetBatch().GetSeries() {
		key := tenant + "/" + series.GetMetric()
		for _, smp := range series.GetSamples() {
			if smp.GetTimestampMs() <= c.s.last[key] {
				continue
			}
			c.s.last[key] = smp.GetTimestampMs()
			c.s.got[smp.GetValue()] = true
		}
	}
	return &storagev1.WriteResponse{}, nil
}

// broker is an in-process Kafka broker, so the tests need no Docker.
type broker struct {
	t        *testing.T
	addrs    []string
	producer *kgo.Client
	admin    *kadm.Client
	parts    int32
	next     int // id of the next record; also its value and timestamp
}

func newBroker(t *testing.T, partitions int32) *broker {
	t.Helper()
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(partitions, topic))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	producer, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(producer.Close)
	return &broker{t: t, addrs: cluster.ListenAddrs(), producer: producer, admin: kadm.NewClient(producer), parts: partitions}
}

func (b *broker) send(partition int32, value []byte) {
	b.t.Helper()
	r := &kgo.Record{Topic: topic, Partition: partition, Value: value}
	if err := b.producer.ProduceSync(context.Background(), r).FirstErr(); err != nil {
		b.t.Fatal(err)
	}
}

// produce writes n one-sample records. There are two series per partition, of
// two tenants.
func (b *broker) produce(n int) {
	b.t.Helper()
	records := make([]*kgo.Record, n)
	for i := range records {
		b.next++
		series := b.next % (2 * int(b.parts))
		value, err := proto.Marshal(&metricsv1.MetricBatch{
			TenantId: []string{"a", "b"}[series/int(b.parts)],
			Series: []*metricsv1.TimeSeries{{
				Metric:  fmt.Sprintf("m%d", series),
				Samples: []*metricsv1.Sample{{TimestampMs: int64(b.next), Value: float64(b.next)}},
			}},
		})
		if err != nil {
			b.t.Fatal(err)
		}
		records[i] = &kgo.Record{Topic: topic, Partition: int32(series) % b.parts, Value: value}
	}
	if err := b.producer.ProduceSync(context.Background(), records...).FirstErr(); err != nil {
		b.t.Fatal(err)
	}
}

// committed is how many records the group has committed, over all partitions.
func (b *broker) committed() int {
	offsets, err := b.admin.FetchOffsets(context.Background(), group)
	if err != nil {
		return 0
	}
	total := 0
	for p := range b.parts {
		if o, ok := offsets.Lookup(topic, p); ok && o.At > 0 {
			total += int(o.At)
		}
	}
	return total
}

type running struct {
	w    *Worker
	stop func()
}

func startWorker(t *testing.T, b *broker, storage storagev1.StorageServiceClient) running {
	t.Helper()
	w := New(slog.New(slog.NewTextHandler(io.Discard, nil)), prometheus.NewRegistry(), storage)
	kc, err := kgo.NewClient(append(w.Options(group, topic),
		kgo.SeedBrokers(b.addrs...), kgo.HeartbeatInterval(100*time.Millisecond))...)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx, kc) }()
	stop := sync.OnceFunc(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Run returned %v", err)
			}
		case <-time.After(20 * time.Second):
			t.Error("the worker did not stop")
		}
		kc.Close()
	})
	t.Cleanup(stop)
	return running{w: w, stop: stop}
}

func counter(c prometheus.Collector) float64 {
	reg := prometheus.NewRegistry()
	reg.MustRegister(c)
	families, _ := reg.Gather()
	var total float64
	for _, f := range families {
		for _, m := range f.GetMetric() {
			total += m.GetCounter().GetValue()
		}
	}
	return total
}

func TestWritesThenCommitsAndSkipsAnUndecodableRecord(t *testing.T) {
	b := newBroker(t, 1)
	b.produce(1)
	b.send(0, []byte("not protobuf")) // must be skipped, not block the partition
	b.produce(1)

	s := newStore()
	c := &client{s: s, fail: func(call int) bool { return call == 1 }}
	w := startWorker(t, b, c)

	testutil.Eventually(t, 20*time.Second, func() bool { return b.committed() == 3 }, "all three records committed")
	if s.stored() != 2 {
		t.Errorf("stored %d records, want 2", s.stored())
	}
	if got := counter(w.w.dropped); got != 1 {
		t.Errorf("dropped = %v, want 1", got)
	}
	if got := counter(w.w.retries); got != 1 {
		t.Errorf("retries = %v, want 1", got)
	}
}

func TestNothingIsCommittedBeforeStoragedAcknowledges(t *testing.T) {
	b := newBroker(t, 2)
	b.produce(20)
	s := newStore()
	c := &client{s: s}
	c.down.Store(true)
	startWorker(t, b, c)

	testutil.Eventually(t, 20*time.Second, func() bool { return c.tries.Load() >= 3 }, "the worker to keep trying")
	if got := b.committed(); got != 0 {
		t.Fatalf("committed %d records that storaged never acknowledged", got)
	}
	c.down.Store(false)
	testutil.Eventually(t, 20*time.Second, func() bool { return b.committed() == 20 && s.stored() == 20 }, "everything stored and committed")
}

func TestShutdownCommitsWhatStoragedAcknowledged(t *testing.T) {
	b := newBroker(t, 4)
	b.produce(80) // 20 per partition
	s := newStore()
	c := &client{s: s, fail: func(call int) bool { return call > 2 }} // one partition: two tenants
	w := startWorker(t, b, c)

	testutil.Eventually(t, 20*time.Second, func() bool { return c.tries.Load() >= 4 }, "the worker to be stuck on the second partition")
	w.stop()
	if got := b.committed(); got != 20 || s.stored() != 20 {
		t.Fatalf("after shutdown: %d committed, %d stored; want the 20 of the one partition written", got, s.stored())
	}

	startWorker(t, b, &client{s: s})
	testutil.Eventually(t, 20*time.Second, func() bool { return b.committed() == 80 && s.stored() == 80 }, "the next worker to write the rest")
}

// A worker stuck on a storaged that is down must not keep the group from
// rebalancing: the next member would wait for the rebalance timeout (a minute)
// and the stuck one would be thrown out of the group.
func TestAStorageOutageDoesNotHoldUpARebalance(t *testing.T) {
	b := newBroker(t, 4)
	b.produce(40)
	s := newStore()
	stuck := &client{s: s}
	stuck.down.Store(true)
	a := startWorker(t, b, stuck)
	testutil.Eventually(t, 20*time.Second, func() bool { return stuck.tries.Load() >= 2 }, "the first worker to be retrying")

	startWorker(t, b, &client{s: s}) // a second member with a working storaged
	testutil.Eventually(t, 30*time.Second, func() bool { return s.stored() > 0 }, "the new member to get partitions and write them")
	if counter(a.w.rewinds) == 0 {
		t.Error("the stuck worker never stepped aside")
	}

	stuck.down.Store(false)
	testutil.Eventually(t, 30*time.Second, func() bool { return s.stored() == 40 && b.committed() == 40 },
		"nothing lost: what the stuck worker gave up is written too")
}

// Members joining and leaving while storaged fails now and then: every record
// still arrives, and in order within its series.
func TestNothingIsLostWhileMembersComeAndGo(t *testing.T) {
	b := newBroker(t, 8)
	s := newStore()
	flaky := func() *client { return &client{s: s, fail: func(call int) bool { return call%7 == 0 }} }

	const step = 400
	total := 0
	produce := func() { b.produce(step); total += step }
	progressed := func() {
		t.Helper()
		want := total - step/2
		testutil.Eventually(t, 60*time.Second, func() bool { return s.stored() >= want }, "consumption to move on")
	}

	produce()
	w1 := startWorker(t, b, flaky())
	produce()
	w2 := startWorker(t, b, flaky())
	produce()
	progressed()
	w3 := startWorker(t, b, flaky())
	produce()
	w1.stop()
	produce()
	progressed()
	w2.stop()
	produce()
	startWorker(t, b, flaky())
	produce()
	w3.stop()
	produce()

	testutil.Eventually(t, 60*time.Second, func() bool { return s.stored() == total && b.committed() == total },
		fmt.Sprintf("all %d records stored and committed", total))
}
