package sink

import (
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	"watchtower/internal/kafka"
	metricsv1 "watchtower/proto/metrics/v1"
	telemetryv1 "watchtower/proto/telemetry/v1"
)

// Records are split so that none comes near the broker's size limit (1 MB by
// default): a record it refuses would be retried by the agent for ever.
const (
	maxSamplesPerRecord = 10_000
	maxLogBytes         = 512 << 10
)

// BatchIDHeader is the record header carrying the batch_id the record came in.
const BatchIDHeader = "batch_id"

// KafkaOptions configures a Kafka sink.
type KafkaOptions struct {
	Brokers []string // required

	MetricsTopic string // default "metrics"
	LogsTopic    string // default "logs"

	// DeliveryTimeout is the longest Produce waits, whatever its context, and how
	// long a record not yet sent to the broker may wait before it is given up.
	// Default 30s.
	//
	// A record that was sent and never answered cannot be given up, since it may
	// have been written. It stays buffered until the broker is back.
	DeliveryTimeout time.Duration

	Client []kgo.Opt // extra client options
}

// Kafka is the Sink that writes to Kafka.
//
// Metrics go out one record per series and logs one record per label set, keyed
// by a hash of the tenant and those labels, so a series always lands on the same
// partition and keeps its order there. Produce returns nil only once every record
// of the batch is acknowledged by all in-sync replicas.
type Kafka struct {
	client                  *kgo.Client
	metricsTopic, logsTopic string
	timeout                 time.Duration

	// Records are produced under this context, not the request's; see Produce.
	ctx    context.Context
	cancel context.CancelFunc
}

var _ Sink = (*Kafka)(nil)

// NewKafka creates the producer. It does not connect, so ingest can start while
// the broker is down and refuse batches until it is up.
func NewKafka(opts KafkaOptions) (*Kafka, error) {
	if len(opts.Brokers) == 0 {
		return nil, errors.New("kafka sink: no brokers")
	}
	opts.MetricsTopic = cmp.Or(opts.MetricsTopic, kafka.MetricsTopic)
	opts.LogsTopic = cmp.Or(opts.LogsTopic, kafka.LogsTopic)
	opts.DeliveryTimeout = cmp.Or(opts.DeliveryTimeout, 30*time.Second)

	client, err := kgo.NewClient(append([]kgo.Opt{
		kgo.SeedBrokers(opts.Brokers...),
		// The producer is idempotent by default, which is what keeps records in
		// order in a partition when a request to the broker is retried.
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
		kgo.RecordDeliveryTimeout(opts.DeliveryTimeout),
		kgo.ProducerLinger(5 * time.Millisecond),
		// Records that cannot be given up pile up during an outage; past these
		// bounds new batches are refused instead.
		kgo.MaxBufferedRecords(100_000),
		kgo.MaxBufferedBytes(256 << 20),
	}, opts.Client...)...)
	if err != nil {
		return nil, fmt.Errorf("kafka sink: %w", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Kafka{
		client: client, metricsTopic: opts.MetricsTopic, logsTopic: opts.LogsTopic,
		timeout: opts.DeliveryTimeout, ctx: ctx, cancel: cancel,
	}, nil
}

// Client is the underlying client, for setting up topics.
func (k *Kafka) Client() *kgo.Client { return k.client }

// Close gives up on any record not yet written. Their batches were never
// acknowledged.
func (k *Kafka) Close() {
	k.cancel()
	k.client.Close()
}

// Produce writes the batch and waits for the broker to acknowledge all of it.
//
// When ctx ends first, or after DeliveryTimeout, it returns at once, and the
// records may still be written.
// That is why they are not produced under ctx: the client fails a whole
// partition's buffer according to the context of its first record, so one
// cancelled request would fail other requests' records with it. A retry of the
// batch then writes some samples twice, which storage drops.
func (k *Kafka) Produce(ctx context.Context, tenantID string, req *telemetryv1.WriteRequest) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, k.timeout)
	defer cancel()
	records, err := k.records(tenantID, req)
	if err != nil {
		return err
	}
	if len(records) == 0 {
		return nil
	}

	var (
		mu     sync.Mutex
		failed error
		left   = len(records)
		done   = make(chan struct{})
	)
	promise := func(_ *kgo.Record, err error) {
		mu.Lock()
		defer mu.Unlock()
		if err != nil && failed == nil {
			failed = err
		}
		if left--; left == 0 {
			close(done)
		}
	}
	for _, r := range records {
		// TryProduce never blocks: a full buffer is an error the agent retries.
		k.client.TryProduce(k.ctx, r, promise)
	}

	select {
	case <-done:
		mu.Lock()
		defer mu.Unlock()
		if failed != nil {
			return fmt.Errorf("kafka produce: %w", failed)
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// records turns a validated batch into Kafka records.
func (k *Kafka) records(tenantID string, req *telemetryv1.WriteRequest) ([]*kgo.Record, error) {
	headers := []kgo.RecordHeader{{Key: BatchIDHeader, Value: []byte(req.GetBatchId())}}
	var out []*kgo.Record
	add := func(topic, identity string, msg proto.Message) error {
		value, err := proto.Marshal(msg)
		if err != nil {
			return fmt.Errorf("encode record: %w", err)
		}
		out = append(out, &kgo.Record{Topic: topic, Key: partitionKey(identity), Value: value, Headers: headers})
		return nil
	}

	// A batch may list a series twice; its samples go together.
	var order []string
	series := map[string]*metricsv1.TimeSeries{}
	for _, s := range req.GetSeries() {
		id := identity(tenantID, s.GetLabels())
		ts := series[id]
		if ts == nil {
			ts = timeSeries(s.GetLabels())
			series[id], order = ts, append(order, id)
		}
		for _, smp := range s.GetSamples() {
			ts.Samples = append(ts.Samples, &metricsv1.Sample{TimestampMs: smp.GetTsMs(), Value: smp.GetValue()})
		}
	}
	for _, id := range order {
		ts := series[id]
		// Storage drops a sample no newer than the last, so give it them in order.
		slices.SortStableFunc(ts.Samples, func(a, b *metricsv1.Sample) int { return cmp.Compare(a.TimestampMs, b.TimestampMs) })
		for chunk := range slices.Chunk(ts.Samples, maxSamplesPerRecord) {
			err := add(k.metricsTopic, id, &metricsv1.MetricBatch{
				TenantId: tenantID,
				Series:   []*metricsv1.TimeSeries{{Metric: ts.Metric, Labels: ts.Labels, Samples: chunk}},
			})
			if err != nil {
				return nil, err
			}
		}
	}

	// Log lines with the same labels share records, in the order they came.
	order = order[:0]
	logs := map[string][]*telemetryv1.LogLine{}
	for _, l := range req.GetLogs() {
		id := identity(tenantID, l.GetLabels())
		if _, ok := logs[id]; !ok {
			order = append(order, id)
		}
		logs[id] = append(logs[id], l)
	}
	for _, id := range order {
		lines := logs[id]
		for len(lines) > 0 {
			n, size := 1, proto.Size(lines[0])
			for n < len(lines) && size+proto.Size(lines[n]) <= maxLogBytes {
				size += proto.Size(lines[n])
				n++
			}
			err := add(k.logsTopic, id, &telemetryv1.WriteRequest{TenantId: tenantID, BatchId: req.GetBatchId(), Logs: lines[:n]})
			if err != nil {
				return nil, err
			}
			lines = lines[n:]
		}
	}
	return out, nil
}

// identity encodes a tenant and a label set so that two different ones can never
// encode alike: every string is preceded by its length.
func identity(tenantID string, labels map[string]string) string {
	var b []byte
	add := func(s string) {
		b = binary.AppendUvarint(b, uint64(len(s)))
		b = append(b, s...)
	}
	add(tenantID)
	for _, name := range slices.Sorted(maps.Keys(labels)) {
		add(name)
		add(labels[name])
	}
	return string(b)
}

// partitionKey is the hash of an identity, the key of its records.
func partitionKey(identity string) []byte {
	h := fnv.New64a()
	_, _ = h.Write([]byte(identity))
	return h.Sum(nil)
}

// timeSeries converts a label set to the storage form: the name apart, the other
// labels sorted.
func timeSeries(labels map[string]string) *metricsv1.TimeSeries {
	ts := &metricsv1.TimeSeries{Metric: labels["__name__"]}
	for _, name := range slices.Sorted(maps.Keys(labels)) {
		if name != "__name__" {
			ts.Labels = append(ts.Labels, &metricsv1.Label{Name: name, Value: labels[name]})
		}
	}
	return ts
}
