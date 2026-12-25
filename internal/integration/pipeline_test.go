package integration

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"watchtower/internal/agent/collect"
	"watchtower/internal/agent/item"
	"watchtower/internal/ingest/auth"
	"watchtower/internal/ingest/server"
	"watchtower/internal/ingest/sink"
	"watchtower/internal/kafka"
	"watchtower/internal/testutil"
	"watchtower/internal/worker"
	storagev1 "watchtower/proto/storage/v1"
)

// stepCollector produces one sample for each of its series per collection, with
// a timestamp no other sample of that series has, and a value no other sample
// has. That makes loss visible under storage's rule of dropping what is not newer.
type stepCollector struct {
	series int

	mu      sync.Mutex
	stopped bool
	lastTs  int64
	n       int // samples produced
}

func (c *stepCollector) Name() string { return "step" }

func (c *stepCollector) Collect(context.Context) ([]item.Item, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stopped {
		return nil, nil
	}
	c.lastTs = max(time.Now().UnixMilli(), c.lastTs+1)
	items := make([]item.Item, c.series)
	for i := range items {
		c.n++
		items[i] = item.Sample(map[string]string{"__name__": "step_metric", "series": fmt.Sprint(i)}, c.lastTs, float64(c.n))
	}
	return items, nil
}

func (c *stepCollector) produced() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n
}

func (c *stepCollector) stop() {
	c.mu.Lock()
	c.stopped = true
	c.mu.Unlock()
}

// fakeStoraged serves the storage API with the rule the pipeline relies on. It
// can be stopped and started again on the same address, keeping what it stored,
// as the real one will with its write-ahead log.
type fakeStoraged struct {
	storagev1.UnimplementedStorageServiceServer
	t    *testing.T
	addr string
	srv  *grpc.Server

	mu     sync.Mutex
	last   map[string]int64
	values map[float64]bool
}

func (f *fakeStoraged) Write(_ context.Context, in *storagev1.WriteRequest) (*storagev1.WriteResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, s := range in.GetBatch().GetSeries() {
		key := in.GetBatch().GetTenantId() + "/" + s.GetMetric()
		for _, l := range s.GetLabels() {
			key += "," + l.GetName() + "=" + l.GetValue()
		}
		for _, smp := range s.GetSamples() {
			if smp.GetTimestampMs() > f.last[key] {
				f.last[key] = smp.GetTimestampMs()
				f.values[smp.GetValue()] = true
			}
		}
	}
	return &storagev1.WriteResponse{}, nil
}

func (f *fakeStoraged) start() {
	f.t.Helper()
	addr := f.addr
	if addr == "" {
		addr = "127.0.0.1:0"
	}
	var lis net.Listener
	testutil.Eventually(f.t, 10*time.Second, func() bool {
		l, err := net.Listen("tcp", addr)
		lis = l
		return err == nil
	}, "bind "+addr)
	f.addr = lis.Addr().String()
	f.srv = grpc.NewServer()
	storagev1.RegisterStorageServiceServer(f.srv, f)
	go func(s *grpc.Server) { _ = s.Serve(lis) }(f.srv)
}

func (f *fakeStoraged) stop() { f.srv.Stop() }

func (f *fakeStoraged) stored() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.values)
}

// startKafkaIngest runs ingest with the Kafka sink and returns its address.
func startKafkaIngest(t *testing.T, brokers []string) string {
	t.Helper()
	store, err := auth.Parse(defaultTenants(), 10_000)
	if err != nil {
		t.Fatal(err)
	}
	k, err := sink.NewKafka(sink.KafkaOptions{Brokers: brokers})
	if err != nil {
		t.Fatal(err)
	}
	grpcLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	httpLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := server.New(server.Options{Auth: store, Sink: k, ShutdownGrace: time.Second, Registry: prometheus.NewRegistry()})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Run(ctx, grpcLis, httpLis) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("ingest: %v", err)
		}
		k.Close()
	})
	return grpcLis.Addr().String()
}

// startWorker runs a real worker against the broker and storaged, and returns a
// function that stops it.
func startWorker(t *testing.T, brokers []string, storagedAddr string) (stop func()) {
	t.Helper()
	conn, err := grpc.NewClient(storagedAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	w := worker.New(slog.New(slog.NewTextHandler(io.Discard, nil)), prometheus.NewRegistry(), storagev1.NewStorageServiceClient(conn))
	kc, err := kgo.NewClient(append(w.Options("pipeline", kafka.MetricsTopic), kgo.SeedBrokers(brokers...))...)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx, kc) }()
	stop = sync.OnceFunc(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("worker: %v", err)
		}
		kc.Close()
		_ = conn.Close()
	})
	t.Cleanup(stop)
	return stop
}

// Phase 2a: data flows agent → ingest → Kafka → worker → storaged, and nothing is
// lost while storaged and the worker are restarted.
func TestPipelineThroughKafkaSurvivesRestarts(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1),
		kfake.SeedTopics(kafka.DefaultPartitions, kafka.MetricsTopic, kafka.LogsTopic))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	brokers := cluster.ListenAddrs()

	storaged := &fakeStoraged{t: t, last: map[string]int64{}, values: map[float64]bool{}}
	storaged.start()
	t.Cleanup(func() { storaged.stop() })

	ingestAddr := startKafkaIngest(t, brokers)
	stopWorker := startWorker(t, brokers, storaged.addr)

	col := &stepCollector{series: 20}
	ag := startAgent(t, ingestAddr, keyAcme, newFakeCollector(0, 0), func(s *agentSetup) {
		s.opts.Collectors = []collect.Collector{col}
		s.cfg.BatchMaxItems = 100
	})
	waitFor(t, 30*time.Second, "data to reach storaged", func() bool { return storaged.stored() >= 200 })

	// storaged goes down. Ingest and the agent carry on: Kafka holds the data.
	storaged.stop()
	mark := col.produced()
	sent := func() float64 { return readTotals(ag.a.Registry()).sent["sample"] }
	waitFor(t, 30*time.Second, "ingest to keep accepting while storaged is down", func() bool {
		return sent() >= float64(mark+400)
	})

	// The worker is restarted too, while it has data it could not write.
	stopWorker()
	storaged.start()
	startWorker(t, brokers, storaged.addr)

	col.stop()
	want := col.produced()
	waitFor(t, 60*time.Second, "every sample produced to be stored", func() bool { return storaged.stored() == want })
	tt := readTotals(ag.a.Registry())
	if tt.dropped["sample"] != 0 || tt.rejected["sample"] != 0 {
		t.Errorf("the agent dropped %v and had %v rejected", tt.dropped["sample"], tt.rejected["sample"])
	}
	t.Logf("%d samples produced, %d stored", want, storaged.stored())
}
