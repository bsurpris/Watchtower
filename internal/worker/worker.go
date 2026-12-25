// Package worker moves metric records from Kafka to storaged. An offset is
// committed only after storaged has acknowledged the data before it, so a crash
// or a rebalance makes records arrive again instead of losing them: delivery is
// at least once, and storaged has to tolerate repeats.
//
// Every worker writes a partition in offset order, starting at or before the
// committed offset. A sample can therefore only be behind one already stored if
// it has been stored itself, which is what lets storaged drop it.
package worker

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"watchtower/internal/clock"
	"watchtower/internal/ratelog"
	metricsv1 "watchtower/proto/metrics/v1"
	storagev1 "watchtower/proto/storage/v1"
)

const (
	pollRecords   = 5000
	windowBytes   = 1 << 20 // encoded records per round of writes; storaged accepts 4 MiB
	writeTimeout  = 5 * time.Second
	commitTimeout = 5 * time.Second
	maxBackoff    = 5 * time.Second
)

// errRebalance stops the work on a poll so that a waiting rebalance can go ahead.
var errRebalance = errors.New("a rebalance is waiting")

type partition struct {
	topic string
	id    int32
}

// Worker consumes records and writes them to storaged.
type Worker struct {
	log     *slog.Logger
	storage storagev1.StorageServiceClient
	rl      *ratelog.Limiter

	// blocked holds a token while a rebalance is waiting for the current poll.
	blocked chan struct{}

	mu sync.Mutex
	// pending is, per partition, the last record storaged has acknowledged whose
	// offset is not yet committed.
	pending map[partition]*kgo.Record

	written, samples, retries, rewinds, commitErrors prometheus.Counter
	dropped                                          *prometheus.CounterVec
}

// New returns a worker that writes to storage.
func New(log *slog.Logger, reg prometheus.Registerer, storage storagev1.StorageServiceClient) *Worker {
	counter := func(name, help string) prometheus.Counter {
		c := prometheus.NewCounter(prometheus.CounterOpts{Name: name, Help: help})
		reg.MustRegister(c)
		return c
	}
	w := &Worker{
		log:          log,
		storage:      storage,
		rl:           ratelog.New(clock.Real{}, 10*time.Second),
		blocked:      make(chan struct{}, 1),
		pending:      map[partition]*kgo.Record{},
		written:      counter("worker_batches_written_total", "Writes storaged acknowledged."),
		samples:      counter("worker_samples_written_total", "Samples in the writes storaged acknowledged."),
		retries:      counter("worker_write_retries_total", "Failed writes that will be tried again."),
		rewinds:      counter("worker_rebalance_rewinds_total", "Polls cut short to let a rebalance happen."),
		commitErrors: counter("worker_commit_errors_total", "Offset commits that failed."),
		dropped: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "worker_records_dropped_total",
			Help: "Kafka records skipped because they can never be stored.",
		}, []string{"reason"}),
	}
	reg.MustRegister(w.dropped)
	return w
}

// Options are the consumer settings the worker's guarantees depend on. The client
// given to Run must be built with them.
func (w *Worker) Options(group, topic string) []kgo.Opt {
	return []kgo.Opt{
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		// A group with no committed offset starts with the oldest records, not
		// with whatever arrives after it joins.
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),    // offsets are committed by hand, after storaged confirms
		kgo.BlockRebalanceOnPoll(), // partitions stay put while a poll is being processed
		kgo.OnPartitionsRevoked(w.revoked),
		kgo.OnPartitionsLost(w.lost),
		kgo.OnPartitionsCallbackBlocked(w.rebalanceWaiting),
	}
}

// Run consumes until ctx is cancelled or the client is closed. What storaged has
// acknowledged by then is committed before it returns.
func (w *Worker) Run(ctx context.Context, client *kgo.Client) error {
	// The client blocks rebalances after every poll; this releases it on the way out.
	defer client.AllowRebalance()

	for {
		fetches := client.PollRecords(ctx, pollRecords)
		if fetches.IsClientClosed() || ctx.Err() != nil {
			return nil
		}
		fetches.EachError(func(topic string, p int32, err error) {
			if w.rl.Allow("fetch") {
				w.log.Warn("kafka fetch failed", "topic", topic, "partition", p, "err", err)
			}
		})
		w.process(ctx, client, fetches)

		select { // whatever was waiting can run now
		case <-w.blocked:
		default:
		}
		client.AllowRebalance()
	}
}

// process writes one poll to storaged and commits what was written.
func (w *Worker) process(ctx context.Context, client *kgo.Client, fetches kgo.Fetches) {
	var parts []kgo.FetchTopicPartition
	fetches.EachPartition(func(p kgo.FetchTopicPartition) {
		if len(p.Records) > 0 {
			parts = append(parts, p)
		}
	})

	for i, p := range parts {
		done, err := w.writePartition(ctx, p.Records, i > 0)
		if errors.Is(err, errRebalance) {
			w.commit(ctx, client)
			w.rewind(client, parts[i:], done)
			return
		}
		if err != nil {
			break // shutting down: the rest is read again by whoever comes next
		}
	}
	w.commit(ctx, client)
}

// writePartition writes a partition's records in order, a window at a time, and
// returns how many are done. It stops between windows for a waiting rebalance,
// but never before the first window of a poll.
func (w *Worker) writePartition(ctx context.Context, records []*kgo.Record, mayYield bool) (int, error) {
	done := 0
	for done < len(records) {
		if mayYield || done > 0 {
			select {
			case <-w.blocked:
				return done, errRebalance
			default:
			}
		}
		batches, n := w.window(records[done:])
		for _, b := range batches {
			if err := w.write(ctx, records[done], b); err != nil {
				return done, err
			}
		}
		done += n

		last := records[done-1]
		w.mu.Lock()
		w.pending[partition{last.Topic, last.Partition}] = last
		w.mu.Unlock()
	}
	return done, nil
}

// rewind makes the client fetch again from the first record not written: record
// done of the first partition, and everything of the others.
func (w *Worker) rewind(client *kgo.Client, parts []kgo.FetchTopicPartition, done int) {
	offsets := map[string]map[int32]kgo.EpochOffset{}
	for i, p := range parts {
		from := 0
		if i == 0 {
			from = done
		}
		if from >= len(p.Records) {
			continue
		}
		if offsets[p.Topic] == nil {
			offsets[p.Topic] = map[int32]kgo.EpochOffset{}
		}
		r := p.Records[from]
		offsets[p.Topic][p.Partition] = kgo.EpochOffset{Epoch: r.LeaderEpoch, Offset: r.Offset}
	}
	client.SetOffsets(offsets) // safe here: no rebalance can run until AllowRebalance
	w.rewinds.Inc()
}

// tenantBatch is one Write: the series of one tenant in a window of records.
type tenantBatch struct {
	batch   *metricsv1.MetricBatch
	records int
}

// window decodes the next records, up to windowBytes, into one batch per tenant.
// It returns how many records it took, which is at least one.
func (w *Worker) window(records []*kgo.Record) ([]tenantBatch, int) {
	var out []tenantBatch
	index := map[string]int{}
	n, size := 0, 0
	for n < len(records) && (n == 0 || size+len(records[n].Value) <= windowBytes) {
		rec := records[n]
		n++
		size += len(rec.Value)

		batch := new(metricsv1.MetricBatch)
		if err := proto.Unmarshal(rec.Value, batch); err != nil {
			// Retrying cannot fix this, and one bad record must not block the partition.
			w.log.Error("dropping undecodable record",
				"topic", rec.Topic, "partition", rec.Partition, "offset", rec.Offset, "err", err)
			w.dropped.WithLabelValues("decode").Inc()
			continue
		}
		i, ok := index[batch.GetTenantId()]
		if !ok {
			i = len(out)
			index[batch.GetTenantId()] = i
			out = append(out, tenantBatch{batch: &metricsv1.MetricBatch{TenantId: batch.GetTenantId()}})
		}
		// Appending keeps the records' order, and with it each series' order.
		out[i].batch.Series = append(out[i].batch.Series, batch.GetSeries()...)
		out[i].records++
	}
	return out, n
}

// write retries with backoff until storaged accepts the batch, because giving up
// would lose it. Only a rejection that cannot change on retry is dropped. It
// returns an error if ctx ends or a rebalance is waiting before storaged answers.
func (w *Worker) write(ctx context.Context, first *kgo.Record, b tenantBatch) error {
	backoff := 100 * time.Millisecond
	for {
		callCtx, cancel := context.WithTimeout(ctx, writeTimeout)
		_, err := w.storage.Write(callCtx, &storagev1.WriteRequest{Batch: b.batch})
		cancel()

		switch {
		case err == nil:
			w.written.Inc()
			for _, s := range b.batch.GetSeries() {
				w.samples.Add(float64(len(s.GetSamples())))
			}
			return nil
		case ctx.Err() != nil:
			return ctx.Err()
		case status.Code(err) == codes.InvalidArgument:
			w.log.Error("storaged rejected a batch, dropping it", "tenant", b.batch.GetTenantId(), "records", b.records,
				"topic", first.Topic, "partition", first.Partition, "from_offset", first.Offset, "err", err)
			w.dropped.WithLabelValues("rejected").Add(float64(b.records))
			return nil
		}

		w.retries.Inc()
		if w.rl.Allow("write") {
			w.log.Warn("write to storaged failed, retrying", "err", err, "backoff", backoff.String())
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-w.blocked:
			return errRebalance
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, maxBackoff)
	}
}

// commit commits everything storaged has acknowledged. It still runs when ctx is
// cancelled, so a shutdown does not throw away finished work. A failed commit
// stays pending for the next one.
func (w *Worker) commit(ctx context.Context, client *kgo.Client) {
	w.commitPending(context.WithoutCancel(ctx), client, func(partition) bool { return true })
}

func (w *Worker) commitPending(ctx context.Context, client *kgo.Client, include func(partition) bool) {
	w.mu.Lock()
	var records []*kgo.Record
	for p, r := range w.pending {
		if include(p) {
			records = append(records, r)
		}
	}
	w.mu.Unlock()
	if len(records) == 0 {
		return
	}

	ctx, cancel := context.WithTimeout(ctx, commitTimeout)
	defer cancel()
	if err := client.CommitRecords(ctx, records...); err != nil {
		w.commitErrors.Inc()
		w.log.Warn("offset commit failed", "err", err)
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, r := range records {
		if p := (partition{r.Topic, r.Partition}); w.pending[p] == r {
			delete(w.pending, p)
		}
	}
}

// revoked runs before partitions move to another member: it commits what is done
// on them, so the new owner does not repeat it.
func (w *Worker) revoked(ctx context.Context, client *kgo.Client, revoked map[string][]int32) {
	gone := set(revoked)
	w.commitPending(ctx, client, func(p partition) bool { return gone[p] })
	w.forget(gone)
}

// lost runs when partitions are already someone else's, so nothing is committed.
func (w *Worker) lost(_ context.Context, _ *kgo.Client, lost map[string][]int32) {
	w.forget(set(lost))
}

func (w *Worker) rebalanceWaiting(context.Context, *kgo.Client) {
	select {
	case w.blocked <- struct{}{}:
	default:
	}
}

func (w *Worker) forget(gone map[partition]bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for p := range gone {
		delete(w.pending, p)
	}
}

func set(m map[string][]int32) map[partition]bool {
	out := map[partition]bool{}
	for topic, ids := range m {
		for _, id := range ids {
			out[partition{topic, id}] = true
		}
	}
	return out
}
