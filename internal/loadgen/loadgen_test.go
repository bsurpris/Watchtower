package loadgen

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"watchtower/internal/ingest/auth"
	"watchtower/internal/ingest/server"
	"watchtower/internal/ingest/sink"
	"watchtower/internal/ingest/validate"
	"watchtower/internal/testutil"
	telemetryv1 "watchtower/proto/telemetry/v1"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m, testutil.LeakOptions()...) }

// startIngest runs a real ingest server with one tenant and returns its address.
func startIngest(t *testing.T, key string, perSec, burst, maxItems int) (addr string, ms *sink.MemorySink) {
	t.Helper()
	yaml := fmt.Sprintf("tenants:\n  %s:\n    id: t\n    samples_per_sec: %d\n    burst: %d\n", auth.HashKey(key), perSec, burst)
	store, err := auth.Parse([]byte(yaml), maxItems)
	if err != nil {
		t.Fatal(err)
	}
	lim := validate.DefaultLimits()
	lim.MaxItemsPerRequest = maxItems
	ms = sink.NewMemory(sink.MemoryOptions{})
	srv := server.New(server.Options{
		Auth: store, Sink: ms, Limits: lim, ShutdownGrace: time.Second,
		Logger: slog.New(slog.DiscardHandler), Registry: prometheus.NewRegistry(),
	})
	grpcLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	httpLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Run(ctx, grpcLis, httpLis) }()
	t.Cleanup(func() { cancel(); <-done })
	return grpcLis.Addr().String(), ms
}

func TestDirectModeSendsBatchesAndRespectsTheLimit(t *testing.T) {
	addr, ms := startIngest(t, "k", 500, 100, 100)
	stats := &Stats{}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := RunDirect(ctx, DirectConfig{Addr: addr, APIKey: "k", BatchSize: 100, Workers: 2, Compression: "gzip"}, stats); err != nil {
		t.Fatal(err)
	}

	s := stats.Snapshot()
	if s.Accepted == 0 || s.Throttled == 0 {
		t.Fatalf("expected both accepted and throttled requests: %+v", s)
	}
	if s.Failed != 0 {
		t.Errorf("failures other than throttling: %+v", s)
	}
	// 100 burst + 500/s for 2s is about 1100; allow for the final in-flight batch.
	if s.Accepted > 1400 {
		t.Errorf("accepted %d samples in 2s against a 500/s limit", s.Accepted)
	}
	if got := ms.Total().Samples; got < s.Accepted {
		t.Errorf("sink holds %d, but the client was told %d were accepted", got, s.Accepted)
	}
}

func TestDirectModeWithAWrongKeyDropsInsteadOfLooping(t *testing.T) {
	addr, _ := startIngest(t, "right", 1000, 100, 100)
	stats := &Stats{}
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	if err := RunDirect(ctx, DirectConfig{Addr: addr, APIKey: "wrong", BatchSize: 10}, stats); err != nil {
		t.Fatal(err)
	}
	s := stats.Snapshot()
	if s.Accepted != 0 || s.Failed == 0 {
		t.Errorf("a bad key must be counted as failures and never accepted: %+v", s)
	}
}

func TestDirectModeRejectsBadCompression(t *testing.T) {
	if err := RunDirect(context.Background(), DirectConfig{Addr: "127.0.0.1:1", APIKey: "k", Compression: "lz4"}, &Stats{}); err == nil {
		t.Error("an unknown compression must be an error")
	}
}

func TestDirectModePacesToTheRequestedRate(t *testing.T) {
	addr, _ := startIngest(t, "k", 1_000_000, 1_000_000, 100)
	stats := &Stats{}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	began := time.Now()
	if err := RunDirect(ctx, DirectConfig{Addr: addr, APIKey: "k", Rate: 2000, BatchSize: 100, Workers: 2}, stats); err != nil {
		t.Fatal(err)
	}
	rate := float64(stats.Snapshot().Accepted) / time.Since(began).Seconds()
	if rate < 1400 || rate > 2800 {
		t.Errorf("rate = %.0f samples/s, want about 2000", rate)
	}
}

func TestStatsdModeSendsLinesAtTheRateInPackets(t *testing.T) {
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var (
		mu    sync.Mutex
		lines []string
	)
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		buf := make([]byte, 65536)
		for {
			n, _, err := pc.ReadFrom(buf)
			if err != nil {
				return
			}
			mu.Lock()
			lines = append(lines, strings.Split(strings.TrimSpace(string(buf[:n])), "\n")...)
			mu.Unlock()
		}
	}()

	stats := &Stats{}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := RunStatsD(ctx, StatsdConfig{Addr: pc.LocalAddr().String(), Rate: 2000, LinesPerPacket: 10, Metrics: 4}, stats); err != nil {
		t.Fatal(err)
	}
	sent := stats.Snapshot().Sent
	if sent < 1000 || sent > 3500 {
		t.Errorf("sent %d lines in 1s at 2000/s", sent)
	}
	testutil.Eventually(t, 5*time.Second, func() bool { mu.Lock(); defer mu.Unlock(); return int64(len(lines)) >= sent*9/10 }, "the packets to arrive")
	pc.Close()
	<-readDone

	mu.Lock()
	defer mu.Unlock()
	kinds := map[string]bool{}
	for _, l := range lines {
		switch {
		case strings.HasSuffix(l, "|c") || strings.Contains(l, "|c|"):
			kinds["c"] = true
		case strings.HasSuffix(l, "|g"):
			kinds["g"] = true
		case strings.Contains(l, "|ms"):
			kinds["ms"] = true
		default:
			t.Errorf("unexpected line %q", l)
		}
	}
	if len(kinds) != 3 {
		t.Errorf("want counters, gauges and timers, got %v", kinds)
	}
}

// failingClient answers every Write with err.
type failingClient struct {
	telemetryv1.IngestClient
	err error
}

func (c failingClient) Write(context.Context, *telemetryv1.WriteRequest, ...grpc.CallOption) (*telemetryv1.WriteResponse, error) {
	return nil, c.err
}

// overdue is a context whose deadline has passed but whose timer has not fired,
// so Err is still nil. A real context is in this state for a moment at its end.
type overdue struct{ context.Context }

func (overdue) Deadline() (time.Time, bool) { return time.Now().Add(-time.Millisecond), true }

func TestACallCutOffByTheEndOfTheRunIsNotAFailure(t *testing.T) {
	// The parent only bounds the test if the worker wrongly keeps retrying.
	parent, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	stats := &Stats{}
	w := &worker{
		client: failingClient{err: status.Error(codes.DeadlineExceeded, "context deadline exceeded")},
		stats:  stats,
	}
	w.send(overdue{parent}, &telemetryv1.WriteRequest{BatchId: "last"})

	if got := stats.Snapshot(); got.Failed != 0 || got.Requests != 1 {
		t.Errorf("stats = %+v, want one request and no failure", got)
	}
}
