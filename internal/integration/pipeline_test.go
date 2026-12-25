package integration

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"

	"watchtower/internal/agent/collect"
	"watchtower/internal/agent/item"
	"watchtower/internal/ingest/auth"
	"watchtower/internal/ingest/server"
	"watchtower/internal/ingest/sink"
	"watchtower/internal/kafka"
	"watchtower/internal/service"
	"watchtower/internal/storaged"
	"watchtower/internal/worker"
	"watchtower/pkg/tsdb"
	metricsv1 "watchtower/proto/metrics/v1"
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

// storagedNode is a real storaged in a process of its own, so that a test can kill
// it. It keeps its address and data directory when it is started again.
type storagedNode struct {
	t         *testing.T
	addr, dir string
	client    storagev1.StorageServiceClient
	cmd       *exec.Cmd
}

// The test binary runs storaged when it is started with these set; see TestMain.
const (
	storagedAddrEnv = "INTEGRATION_STORAGED_ADDR"
	storagedDirEnv  = "INTEGRATION_STORAGED_DIR"
)

// runStoraged is the main function of that process. Its windows are a second long, so
// that within a test some become segments and the last ones are still in the log.
func runStoraged() {
	service.Main("storaged", "127.0.0.1:0", func(ctx context.Context, env service.Env) error {
		return storaged.Run(ctx, env, storaged.Config{
			GRPCAddr: os.Getenv(storagedAddrEnv),
			DataDir:  os.Getenv(storagedDirEnv),
			Engine:   tsdb.Options{BlockDuration: time.Second, CloseDelay: 100 * time.Millisecond, MaintainEvery: 50 * time.Millisecond},
		})
	})
}

func newStoraged(t *testing.T) *storagedNode {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	n := &storagedNode{t: t, addr: lis.Addr().String(), dir: t.TempDir()}
	_ = lis.Close()
	conn, err := grpc.NewClient(n.addr, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithConnectParams(grpc.ConnectParams{Backoff: backoff.Config{BaseDelay: 50 * time.Millisecond, Multiplier: 1, MaxDelay: 50 * time.Millisecond}}))
	if err != nil {
		t.Fatal(err)
	}
	n.client = storagev1.NewStorageServiceClient(conn)
	t.Cleanup(func() {
		n.kill()
		_ = conn.Close()
	})
	return n
}

func (n *storagedNode) start() {
	n.t.Helper()
	n.cmd = exec.Command(os.Args[0])
	n.cmd.Env = append(os.Environ(), storagedAddrEnv+"="+n.addr, storagedDirEnv+"="+n.dir)
	if err := n.cmd.Start(); err != nil {
		n.t.Fatal(err)
	}
}

// kill ends the process with SIGKILL: it gets no chance to finish anything.
func (n *storagedNode) kill() {
	if n.cmd == nil {
		return
	}
	_ = n.cmd.Process.Kill()
	_ = n.cmd.Wait()
	n.cmd = nil
}

// stored reads back every sample of the tenant, by series.
func (n *storagedNode) stored(tenant string) map[string][]*metricsv1.Sample {
	n.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	stream, err := n.client.Select(ctx, &storagev1.SelectRequest{TenantId: tenant, EndMs: math.MaxInt64}, grpc.WaitForReady(true))
	if err != nil {
		n.t.Fatal(err)
	}
	got := map[string][]*metricsv1.Sample{}
	for {
		msg, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return got
		}
		if err != nil {
			n.t.Fatal(err)
		}
		for _, s := range msg.GetSeries() {
			key := s.GetMetric() + fmt.Sprint(s.GetLabels())
			got[key] = append(got[key], s.GetSamples()...)
		}
	}
}

func (n *storagedNode) count(tenant string) int {
	n.t.Helper()
	total := 0
	for _, samples := range n.stored(tenant) {
		total += len(samples)
	}
	return total
}

func (n *storagedNode) files(pattern string) int {
	n.t.Helper()
	found, err := filepath.Glob(filepath.Join(n.dir, "metrics", pattern))
	if err != nil {
		n.t.Fatal(err)
	}
	return len(found)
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

// Data flows agent → ingest → Kafka → worker → storaged, and nothing is lost or
// stored twice while storaged is killed and the worker is restarted.
func TestPipelineThroughKafkaSurvivesRestarts(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1),
		kfake.SeedTopics(kafka.DefaultPartitions, kafka.MetricsTopic, kafka.LogsTopic))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	brokers := cluster.ListenAddrs()

	storage := newStoraged(t)
	storage.start()

	ingestAddr := startKafkaIngest(t, brokers)
	stopWorker := startWorker(t, brokers, storage.addr)

	const series = 20
	col := &stepCollector{series: series}
	ag := startAgent(t, ingestAddr, keyAcme, newFakeCollector(0, 0), func(s *agentSetup) {
		s.opts.Collectors = []collect.Collector{col}
		s.cfg.BatchMaxItems = 100
	})
	waitFor(t, 30*time.Second, "data to reach a segment", func() bool {
		return storage.files("segments/*.seg") > 0 && storage.count("acme") >= 200
	})

	// storaged is killed while the worker writes to it. Ingest and the agent carry on:
	// Kafka holds the data.
	storage.kill()
	mark := col.produced()
	sent := func() float64 { return readTotals(ag.a.Registry()).sent["sample"] }
	waitFor(t, 30*time.Second, "ingest to keep accepting while storaged is down", func() bool {
		return sent() >= float64(mark+400)
	})

	// The worker is restarted too, while it has data it could not write.
	stopWorker()
	storage.start()
	startWorker(t, brokers, storage.addr)
	waitFor(t, 60*time.Second, "storaged to catch up with the outage", func() bool { return storage.count("acme") >= mark+400 })

	// Killed again, now under the running worker, which has to retry until it is back.
	storage.kill()
	storage.start()

	col.stop()
	want := col.produced()
	waitFor(t, 60*time.Second, "every sample produced to be stored", func() bool { return storage.count("acme") >= want })
	tt := readTotals(ag.a.Registry())
	if tt.dropped["sample"] != 0 || tt.rejected["sample"] != 0 {
		t.Errorf("the agent dropped %v and had %v rejected", tt.dropped["sample"], tt.rejected["sample"])
	}

	// Once more, with nothing left to send: all of it is on disk.
	storage.kill()
	storage.start()
	segments := storage.files("segments/*.seg")
	seen := map[float64]bool{}
	stored := storage.stored("acme")
	for key, samples := range stored {
		for i, smp := range samples {
			if i > 0 && smp.GetTimestampMs() <= samples[i-1].GetTimestampMs() {
				t.Fatalf("%s: sample %d is not newer than the one before", key, i)
			}
			if seen[smp.GetValue()] { // every sample has a value of its own
				t.Fatalf("%s: value %v is stored twice", key, smp.GetValue())
			}
			seen[smp.GetValue()] = true
		}
	}
	for v := 1; v <= want; v++ {
		if !seen[float64(v)] {
			t.Errorf("sample %d was lost", v)
		}
	}
	if len(stored) != series || len(seen) != want {
		t.Errorf("%d series with %d samples, want %d with %d", len(stored), len(seen), series, want)
	}
	if got := storage.count("someone-else"); got != 0 {
		t.Errorf("another tenant sees %d samples", got)
	}
	t.Logf("%d samples produced, %d stored; %d segments at the last restart", want, len(seen), segments)
}
