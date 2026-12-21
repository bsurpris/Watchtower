package main

import (
	"context"
	"io"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	metricsv1 "watchtower/proto/metrics/v1"
	storagev1 "watchtower/proto/storage/v1"
)

// fakeStorage stands in for storaged. It fails the first failFirst calls.
type fakeStorage struct {
	failFirst int

	mu      sync.Mutex
	calls   int
	tenants []string // tenant of each batch it accepted
}

func (f *fakeStorage) Write(_ context.Context, in *storagev1.WriteRequest, _ ...grpc.CallOption) (*storagev1.WriteResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.calls <= f.failFirst {
		return nil, status.Error(codes.Unavailable, "storaged is down")
	}
	f.tenants = append(f.tenants, in.GetBatch().GetTenantId())
	return &storagev1.WriteResponse{}, nil
}

func (f *fakeStorage) snapshot() (calls int, tenants []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls, slices.Clone(f.tenants)
}

func TestConsumeWritesThenCommits(t *testing.T) {
	const topic, group = "metrics", "test-workers"
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// An in-process Kafka broker, so the test needs no Docker.
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, topic))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	brokers := cluster.ListenAddrs()

	producer, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(producer.Close)

	values := [][]byte{}
	for _, tenant := range []string{"a", "b"} {
		v, err := proto.Marshal(&metricsv1.MetricBatch{TenantId: tenant})
		if err != nil {
			t.Fatal(err)
		}
		values = append(values, v)
	}
	values = append(values, []byte("not protobuf")) // must be skipped, not block the partition
	for _, v := range values {
		if err := producer.ProduceSync(ctx, &kgo.Record{Topic: topic, Value: v}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}

	consumer, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(consumer.Close)

	storage := &fakeStorage{failFirst: 1}
	w := newWorker(slog.New(slog.NewTextHandler(io.Discard, nil)), prometheus.NewRegistry(), storage)

	done := make(chan error, 1)
	go func() { done <- w.consume(ctx, consumer) }()

	// All three records are consumed once the group's committed offset reaches 3.
	admin := kadm.NewClient(consumer)
	deadline := time.Now().Add(15 * time.Second)
	for {
		offsets, err := admin.FetchOffsets(ctx, group)
		if o, ok := offsets.Lookup(topic, 0); err == nil && ok && o.At == 3 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("offsets were never committed")
		}
		time.Sleep(50 * time.Millisecond)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("consume returned %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("consume did not stop after cancel")
	}

	calls, tenants := storage.snapshot()
	if !slices.Equal(tenants, []string{"a", "b"}) {
		t.Errorf("stored tenants = %v, want [a b]", tenants)
	}
	if calls != 3 { // one failed attempt that was retried, plus two successes
		t.Errorf("storaged calls = %d, want 3", calls)
	}
	if got := testutil.ToFloat64(w.dropped.WithLabelValues("decode")); got != 1 {
		t.Errorf("decode drops = %v, want 1", got)
	}
}
