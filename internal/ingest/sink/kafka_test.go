package sink

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	"watchtower/internal/kafka"
	metricsv1 "watchtower/proto/metrics/v1"
	telemetryv1 "watchtower/proto/telemetry/v1"
)

const testPartitions = 12

type rig struct {
	cluster *kfake.Cluster
	sink    *Kafka
}

func newRig(t *testing.T, opts KafkaOptions) *rig {
	t.Helper()
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(testPartitions, kafka.MetricsTopic, kafka.LogsTopic))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	opts.Brokers = cluster.ListenAddrs()
	k, err := NewKafka(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(k.Close)
	return &rig{cluster: cluster, sink: k}
}

func (r *rig) produce(t *testing.T, tenant string, req *telemetryv1.WriteRequest) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := r.sink.Produce(ctx, tenant, req); err != nil {
		t.Fatal(err)
	}
}

// read returns every record of topic. It asks the broker for the end offsets
// first, so it also shows what Produce had already written when it returned.
func (r *rig) read(t *testing.T, topic string) []*kgo.Record {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	client, err := kgo.NewClient(kgo.SeedBrokers(r.cluster.ListenAddrs()...),
		kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	ends, err := kadm.NewClient(client).ListEndOffsets(ctx, topic)
	if err != nil {
		t.Fatal(err)
	}
	var want int64
	ends.Each(func(o kadm.ListedOffset) { want += o.Offset })
	var out []*kgo.Record
	for int64(len(out)) < want {
		fetches := client.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("read %d of %d records", len(out), want)
		}
		out = append(out, fetches.Records()...)
	}
	return out
}

func series(name string, ts []int64, labels ...string) *telemetryv1.Series {
	s := &telemetryv1.Series{Labels: map[string]string{"__name__": name}}
	for i := 0; i+1 < len(labels); i += 2 {
		s.Labels[labels[i]] = labels[i+1]
	}
	for _, t := range ts {
		s.Samples = append(s.Samples, &telemetryv1.Sample{TsMs: t, Value: float64(t)})
	}
	return s
}

func decodeMetric(t *testing.T, r *kgo.Record) *metricsv1.MetricBatch {
	t.Helper()
	b := &metricsv1.MetricBatch{}
	if err := proto.Unmarshal(r.Value, b); err != nil {
		t.Fatal(err)
	}
	if len(b.Series) != 1 {
		t.Fatalf("a record holds %d series, want exactly one", len(b.Series))
	}
	return b
}

func TestOneRecordPerSeriesInTheStorageForm(t *testing.T) {
	r := newRig(t, KafkaOptions{})
	r.produce(t, "acme", &telemetryv1.WriteRequest{
		TenantId: "", BatchId: "b1",
		Series: []*telemetryv1.Series{series("cpu", []int64{1, 2}, "zone", "a", "host", "h1"), series("mem", []int64{3})},
	})

	records := r.read(t, kafka.MetricsTopic)
	if len(records) != 2 {
		t.Fatalf("%d records, want 2", len(records))
	}
	for _, rec := range records {
		b := decodeMetric(t, rec)
		if b.TenantId != "acme" {
			t.Errorf("tenant %q: it must be the authenticated one, whatever the request said", b.TenantId)
		}
		if len(rec.Headers) != 1 || rec.Headers[0].Key != BatchIDHeader || string(rec.Headers[0].Value) != "b1" {
			t.Errorf("headers = %v", rec.Headers)
		}
		ts := b.Series[0]
		if ts.Metric != "cpu" {
			continue
		}
		var labels []string
		for _, l := range ts.Labels {
			labels = append(labels, l.Name+"="+l.Value)
		}
		if got := strings.Join(labels, ","); got != "host=h1,zone=a" {
			t.Errorf("labels = %q, want them sorted and without __name__", got)
		}
		if len(ts.Samples) != 2 {
			t.Errorf("%d samples", len(ts.Samples))
		}
	}
}

func TestASeriesStaysOnOnePartitionInOrder(t *testing.T) {
	r := newRig(t, KafkaOptions{})
	const nSeries, nBatches = 40, 15
	for batch := range nBatches {
		req := &telemetryv1.WriteRequest{BatchId: fmt.Sprint(batch)}
		for s := range nSeries {
			req.Series = append(req.Series, series("m", []int64{int64(batch + 1)}, "s", fmt.Sprint(s)))
		}
		r.produce(t, "acme", req)
	}
	// The same labels of another tenant are another series.
	r.produce(t, "other", &telemetryv1.WriteRequest{BatchId: "o", Series: []*telemetryv1.Series{series("m", []int64{1}, "s", "0")}})

	type where struct {
		partition int32
		key       string
		last      int64
		n         int
	}
	seen := map[string]*where{}
	used := map[int32]bool{}
	for _, rec := range r.read(t, kafka.MetricsTopic) { // each partition's records come in order
		b := decodeMetric(t, rec)
		id := b.TenantId + "/" + b.Series[0].Labels[0].Value
		w := seen[id]
		if w == nil {
			w = &where{partition: rec.Partition, key: string(rec.Key)}
			seen[id] = w
		}
		used[rec.Partition] = true
		if rec.Partition != w.partition || string(rec.Key) != w.key {
			t.Fatalf("series %s moved between partitions or keys", id)
		}
		if ts := b.Series[0].Samples[0].TimestampMs; ts <= w.last {
			t.Fatalf("series %s: ts %d after %d", id, ts, w.last)
		} else {
			w.last = ts
		}
		w.n++
	}
	if len(seen) != nSeries+1 || seen["acme/0"].n != nBatches {
		t.Fatalf("%d series seen", len(seen))
	}
	if seen["acme/0"].key == seen["other/0"].key {
		t.Error("two tenants' series share a key")
	}
	if len(used) < testPartitions/2 {
		t.Errorf("40 series use only %d of %d partitions", len(used), testPartitions)
	}
}

func TestIdentityCannotBeConfused(t *testing.T) {
	a := identity("t", map[string]string{"ab": "c"})
	b := identity("t", map[string]string{"a": "bc"})
	c := identity("ta", map[string]string{"b": "c"})
	if a == b || a == c || b == c {
		t.Error("different label sets encode alike")
	}
	// The key is stored in Kafka, so it must not change between builds.
	if got := fmt.Sprintf("%x", partitionKey(identity("acme", map[string]string{"__name__": "cpu"}))); got != "eb43deef7a9be26d" {
		t.Errorf("partition key changed: %s. Series would move to other partitions on upgrade", got)
	}
}

func TestASeriesListedTwiceIsMergedInTimeOrder(t *testing.T) {
	r := newRig(t, KafkaOptions{})
	r.produce(t, "acme", &telemetryv1.WriteRequest{BatchId: "b", Series: []*telemetryv1.Series{
		series("cpu", []int64{30, 40}), series("cpu", []int64{20, 10}),
	}})
	records := r.read(t, kafka.MetricsTopic)
	if len(records) != 1 {
		t.Fatalf("%d records, want 1", len(records))
	}
	var got []int64
	for _, s := range decodeMetric(t, records[0]).Series[0].Samples {
		got = append(got, s.TimestampMs)
	}
	if !slices.Equal(got, []int64{10, 20, 30, 40}) {
		t.Errorf("timestamps = %v", got)
	}
}

func TestLogsGroupByLabelsAndBigGroupsAreSplit(t *testing.T) {
	r := newRig(t, KafkaOptions{})
	req := &telemetryv1.WriteRequest{BatchId: "b"}
	line := func(source, text string) {
		req.Logs = append(req.Logs, &telemetryv1.LogLine{TsMs: int64(len(req.Logs)), Labels: map[string]string{"source": source}, Line: text})
	}
	big := strings.Repeat("x", 60<<10)
	for i := range 30 { // 1.8 MB from one source: more than a record may hold
		line("big.log", fmt.Sprintf("%02d%s", i, big))
	}
	line("small.log", "a")
	line("small.log", "b")
	r.produce(t, "acme", req)

	lines := map[string][]string{}
	records := r.read(t, kafka.LogsTopic)
	for _, rec := range records {
		if len(rec.Value) > maxLogBytes+1024 {
			t.Errorf("record of %d bytes", len(rec.Value))
		}
		msg := &telemetryv1.WriteRequest{}
		if err := proto.Unmarshal(rec.Value, msg); err != nil {
			t.Fatal(err)
		}
		if msg.TenantId != "acme" || msg.BatchId != "b" {
			t.Errorf("tenant %q batch %q", msg.TenantId, msg.BatchId)
		}
		for _, l := range msg.Logs {
			source := l.Labels["source"]
			lines[source] = append(lines[source], l.Line[:min(2, len(l.Line))])
		}
	}
	if len(records) < 5 {
		t.Errorf("%d records; the big source should have been split", len(records))
	}
	if len(lines["big.log"]) != 30 || !slices.IsSorted(lines["big.log"]) || !slices.Equal(lines["small.log"], []string{"a", "b"}) {
		t.Errorf("lines lost or reordered: %v", lines)
	}
}

func TestAHugeSeriesIsSplitInOrder(t *testing.T) {
	r := newRig(t, KafkaOptions{})
	ts := make([]int64, 2*maxSamplesPerRecord+5)
	for i := range ts {
		ts[i] = int64(i + 1)
	}
	r.produce(t, "acme", &telemetryv1.WriteRequest{BatchId: "b", Series: []*telemetryv1.Series{series("cpu", ts)}})

	var got []int64
	records := r.read(t, kafka.MetricsTopic)
	for _, rec := range records {
		for _, s := range decodeMetric(t, rec).Series[0].Samples {
			got = append(got, s.TimestampMs)
		}
	}
	if len(records) != 3 || !slices.Equal(got, ts) {
		t.Errorf("%d records, %d samples", len(records), len(got))
	}
}

func TestProduceFailsWithinTheDeadlineWhenTheBrokerIsGone(t *testing.T) {
	r := newRig(t, KafkaOptions{DeliveryTimeout: 2 * time.Second})
	req := &telemetryv1.WriteRequest{BatchId: "b", Series: []*telemetryv1.Series{series("cpu", []int64{1})}}
	r.produce(t, "acme", req)
	r.cluster.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	began := time.Now()
	err := r.sink.Produce(ctx, "acme", req)
	if err == nil {
		t.Fatal("Produce acknowledged a batch with no broker")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("err = %v, want the request's deadline", err)
	}
	if took := time.Since(began); took > 5*time.Second {
		t.Errorf("took %v", took)
	}

	// With no deadline of its own, the delivery timeout ends it.
	if err := r.sink.Produce(context.Background(), "acme", req); err == nil {
		t.Error("Produce acknowledged a batch with no broker")
	}
}

func TestProduceWithACancelledContextWritesNothing(t *testing.T) {
	r := newRig(t, KafkaOptions{})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := r.sink.Produce(ctx, "acme", &telemetryv1.WriteRequest{BatchId: "b", Series: []*telemetryv1.Series{series("cpu", []int64{1})}})
	if !errors.Is(err, context.Canceled) {
		t.Errorf("err = %v", err)
	}
	if n := len(r.read(t, kafka.MetricsTopic)); n != 0 {
		t.Errorf("%d records written", n)
	}
}
