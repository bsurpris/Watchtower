package main

import (
	"context"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	metricsv1 "watchtower/proto/metrics/v1"
	storagev1 "watchtower/proto/storage/v1"
)

const (
	pollSize     = 500
	writeTimeout = 5 * time.Second
	maxBackoff   = 5 * time.Second
)

type worker struct {
	log     *slog.Logger
	storage storagev1.StorageServiceClient

	written prometheus.Counter
	dropped *prometheus.CounterVec
}

func newWorker(log *slog.Logger, reg prometheus.Registerer, storage storagev1.StorageServiceClient) *worker {
	w := &worker{
		log:     log,
		storage: storage,
		written: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "worker_batches_written_total",
			Help: "Batches accepted by storaged.",
		}),
		dropped: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "worker_records_dropped_total",
			Help: "Kafka records skipped because they can never be stored.",
		}, []string{"reason"}),
	}
	reg.MustRegister(w.written, w.dropped)
	return w
}

// consume reads records until ctx is cancelled. Each poll is written to storaged
// in full before its offsets are committed, so a crash makes Kafka deliver the
// records again instead of losing them. That is at-least-once delivery, which is
// why storaged must tolerate repeats.
func (w *worker) consume(ctx context.Context, kc *kgo.Client) error {
	// The client blocks rebalances after every poll; this releases it on the way out.
	defer kc.AllowRebalance()

	for {
		fetches := kc.PollRecords(ctx, pollSize)
		if fetches.IsClientClosed() || ctx.Err() != nil {
			return nil
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			w.log.Warn("kafka fetch failed", "topic", topic, "partition", partition, "err", err)
		})

		records := fetches.Records()
		for _, rec := range records {
			if err := w.handle(ctx, rec); err != nil {
				return nil // ctx was cancelled mid-write: commit nothing, records are re-read
			}
		}
		if len(records) > 0 {
			if err := kc.CommitRecords(ctx, records...); err != nil {
				w.log.Warn("offset commit failed", "err", err)
			}
		}
		kc.AllowRebalance()
	}
}

// handle stores one record. It returns an error only if ctx ends first.
func (w *worker) handle(ctx context.Context, rec *kgo.Record) error {
	batch := new(metricsv1.MetricBatch)
	if err := proto.Unmarshal(rec.Value, batch); err != nil {
		// Retrying cannot fix this, and one bad record must not block the partition.
		w.log.Error("dropping undecodable record",
			"topic", rec.Topic, "partition", rec.Partition, "offset", rec.Offset, "err", err)
		w.dropped.WithLabelValues("decode").Inc()
		return nil
	}
	return w.write(ctx, rec, batch)
}

// write retries with backoff until storaged accepts the batch, because giving up
// would lose it. Only a rejection that cannot change on retry is dropped.
func (w *worker) write(ctx context.Context, rec *kgo.Record, batch *metricsv1.MetricBatch) error {
	backoff := 100 * time.Millisecond
	for {
		callCtx, cancel := context.WithTimeout(ctx, writeTimeout)
		_, err := w.storage.Write(callCtx, &storagev1.WriteRequest{Batch: batch})
		cancel()

		switch {
		case err == nil:
			w.written.Inc()
			return nil
		case ctx.Err() != nil:
			return ctx.Err()
		case status.Code(err) == codes.InvalidArgument:
			w.log.Error("storaged rejected batch, dropping it",
				"topic", rec.Topic, "partition", rec.Partition, "offset", rec.Offset, "err", err)
			w.dropped.WithLabelValues("rejected").Inc()
			return nil
		}

		w.log.Warn("write to storaged failed, retrying", "err", err, "backoff", backoff)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, maxBackoff)
	}
}
