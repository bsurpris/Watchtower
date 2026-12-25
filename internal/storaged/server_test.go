package storaged

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"watchtower/internal/service"
	"watchtower/internal/testutil"
	"watchtower/pkg/tsdb"
	metricsv1 "watchtower/proto/metrics/v1"
	storagev1 "watchtower/proto/storage/v1"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m, testutil.LeakOptions()...) }

// node is a storaged running in this process.
type node struct {
	storagev1.StorageServiceClient
	reg  *prometheus.Registry
	stop func() // waits for Run to return
}

// freeAddr returns an address nothing listens on: Run does not say which port it got.
func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}

func dial(t *testing.T, addr string) storagev1.StorageServiceClient {
	t.Helper()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.WaitForReady(true)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return storagev1.NewStorageServiceClient(conn)
}

func startNode(t *testing.T, dir string, engine tsdb.Options) *node {
	t.Helper()
	addr := freeAddr(t)
	n := &node{reg: prometheus.NewRegistry(), StorageServiceClient: dial(t, addr)}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		env := service.Env{Log: slog.New(slog.DiscardHandler), Registry: n.reg}
		done <- Run(ctx, env, Config{GRPCAddr: addr, DataDir: dir, Engine: engine})
	}()
	n.stop = sync.OnceFunc(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Run: %v", err)
		}
	})
	t.Cleanup(n.stop)
	return n
}

func (n *node) metric(name string, labels map[string]string) float64 {
	return testutil.Sum(n.reg, name, labels)
}

func ctx(t *testing.T) context.Context {
	t.Helper()
	c, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return c
}

func series(metric string, labels map[string]string, samples ...*metricsv1.Sample) *metricsv1.TimeSeries {
	s := &metricsv1.TimeSeries{Metric: metric, Samples: samples}
	for k, v := range labels {
		s.Labels = append(s.Labels, &metricsv1.Label{Name: k, Value: v})
	}
	return s
}

func sample(ts int64, v float64) *metricsv1.Sample {
	return &metricsv1.Sample{TimestampMs: ts, Value: v}
}

func write(t *testing.T, n *node, tenant string, s ...*metricsv1.TimeSeries) {
	t.Helper()
	if _, err := n.Write(ctx(t), &storagev1.WriteRequest{Batch: &metricsv1.MetricBatch{TenantId: tenant, Series: s}}); err != nil {
		t.Fatal(err)
	}
}

// selectAll returns the values found, by metric and labels, and the number of
// messages they came in.
func selectAll(t *testing.T, n *node, req *storagev1.SelectRequest) (map[string][]float64, int, error) {
	t.Helper()
	stream, err := n.Select(ctx(t), req)
	if err != nil {
		t.Fatal(err)
	}
	got, messages := map[string][]float64{}, 0
	for {
		msg, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return got, messages, nil
		}
		if err != nil {
			return got, messages, err
		}
		messages++
		if size := proto.Size(msg); size > 2<<20 {
			t.Errorf("a message of %d bytes", size)
		}
		for _, s := range msg.GetSeries() {
			key := s.GetMetric()
			for _, l := range s.GetLabels() {
				key += "," + l.GetName() + "=" + l.GetValue()
			}
			for _, smp := range s.GetSamples() {
				got[key] = append(got[key], smp.GetValue())
			}
		}
	}
}

func everything(tenant string, matchers ...*storagev1.LabelMatcher) *storagev1.SelectRequest {
	return &storagev1.SelectRequest{TenantId: tenant, Matchers: matchers, StartMs: 0, EndMs: math.MaxInt64}
}

func TestWriteSelectRestart(t *testing.T) {
	dir, now := t.TempDir(), time.Now().UnixMilli()
	n := startNode(t, dir, tsdb.Options{})
	host := func(h string) map[string]string { return map[string]string{"host": h} }
	write(t, n, "acme",
		series("cpu", host("a"), sample(now, 1), sample(now+1, 2)),
		series("cpu", host("b"), sample(now, 3)),
		series("mem", host("a"), sample(now, 4)))
	write(t, n, "other", series("cpu", host("a"), sample(now, 5)))
	write(t, n, "acme", series("cpu", host("a"), sample(now+1, 2), sample(now+2, 6))) // half of it a repeat

	check := func(n *node) {
		t.Helper()
		for _, c := range []struct {
			req  *storagev1.SelectRequest
			want string
		}{
			{everything("acme"), "map[cpu,host=a:[1 2 6] cpu,host=b:[3] mem,host=a:[4]]"},
			{everything("other"), "map[cpu,host=a:[5]]"},
			{everything("nobody"), "map[]"},
			{everything("acme", &storagev1.LabelMatcher{Name: "__name__", Value: "cpu"}, &storagev1.LabelMatcher{Name: "host", Value: "a"}), "map[cpu,host=a:[1 2 6]]"},
			{&storagev1.SelectRequest{TenantId: "acme", StartMs: now + 1, EndMs: now + 1}, "map[cpu,host=a:[2]]"},
		} {
			got, _, err := selectAll(t, n, c.req)
			if err != nil || fmt.Sprint(got) != c.want {
				t.Errorf("%v: got %v, %v, want %s", c.req, got, err, c.want)
			}
		}
	}
	check(n)
	for name, want := range map[string]float64{"storaged_samples_received_total": 7, "storaged_samples_stored_total": 6, "storaged_series": 4} {
		if got := n.metric(name, nil); got != want {
			t.Errorf("%s = %v, want %v", name, got, want)
		}
	}
	if got := n.metric("storaged_samples_dropped_total", map[string]string{"reason": "not_newer"}); got != 1 {
		t.Errorf("%v repeats counted, want 1", got)
	}
	n.stop()
	check(startNode(t, dir, tsdb.Options{}))
}

// The worker drops a whole write when it is refused, so a bad series must not take
// the good ones along.
func TestWriteSkipsOnlyBadSeries(t *testing.T) {
	n := startNode(t, t.TempDir(), tsdb.Options{Retention: 24 * time.Hour})
	now := time.Now()
	write(t, n, "acme",
		series("", nil, sample(now.UnixMilli(), 1)),
		series("bad", map[string]string{"__name__": "again"}, sample(now.UnixMilli(), 1), sample(now.UnixMilli()+1, 1)),
		series("bad", map[string]string{"x": ""}, sample(now.UnixMilli(), 1)),
		series("empty", nil),
		series("good", nil, sample(now.Add(-48*time.Hour).UnixMilli(), 1), sample(now.UnixMilli(), 2), sample(now.Add(48*time.Hour).UnixMilli(), 3)))
	got, _, err := selectAll(t, n, everything("acme"))
	if err != nil || fmt.Sprint(got) != "map[good:[2]]" {
		t.Errorf("got %v, %v", got, err)
	}
	for reason, want := range map[string]float64{"invalid_series": 4, "too_old": 1, "too_new": 1, "not_newer": 0} {
		if got := n.metric("storaged_samples_dropped_total", map[string]string{"reason": reason}); got != want {
			t.Errorf("%s: %v, want %v", reason, got, want)
		}
	}
}

func TestInvalidRequests(t *testing.T) {
	n := startNode(t, t.TempDir(), tsdb.Options{})
	for name, req := range map[string]*storagev1.WriteRequest{
		"no batch":  {},
		"no tenant": {Batch: &metricsv1.MetricBatch{Series: []*metricsv1.TimeSeries{series("cpu", nil, sample(1, 1))}}},
	} {
		if _, err := n.Write(ctx(t), req); status.Code(err) != codes.InvalidArgument {
			t.Errorf("write, %s: %v", name, err)
		}
	}
	for name, req := range map[string]*storagev1.SelectRequest{
		"no tenant":      {EndMs: 1},
		"backwards":      {TenantId: "acme", StartMs: 2, EndMs: 1},
		"unnamed label":  {TenantId: "acme", Matchers: []*storagev1.LabelMatcher{{Value: "x"}}},
		"no label value": {TenantId: "acme", Matchers: []*storagev1.LabelMatcher{{Name: "x"}}},
	} {
		if _, _, err := selectAll(t, n, req); status.Code(err) != codes.InvalidArgument {
			t.Errorf("select, %s: %v", name, err)
		}
	}
}

// Results far over gRPC's 4 MiB message limit arrive, both many series and one long
// one, in messages below it.
func TestSelectLargeResult(t *testing.T) {
	n := startNode(t, t.TempDir(), tsdb.Options{})
	const long, many = 200_000, 3000
	start := time.Now().UnixMilli() - long
	for from := 0; from < long; from += 50_000 {
		s := series("long", nil)
		for i := from; i < from+50_000; i++ {
			s.Samples = append(s.Samples, sample(start+int64(i), float64(i)))
		}
		write(t, n, "acme", s)
	}
	var batch []*metricsv1.TimeSeries
	for i := range many {
		batch = append(batch, series("many", map[string]string{"i": fmt.Sprint(i), "x": string(make([]byte, 1000))}, sample(start, 1)))
	}
	write(t, n, "acme", batch...)

	got, messages, err := selectAll(t, n, everything("acme"))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != many+1 || len(got["long"]) != long {
		t.Fatalf("%d series, %d samples in the long one", len(got), len(got["long"]))
	}
	for i, v := range got["long"] {
		if v != float64(i) {
			t.Fatalf("sample %d is %v", i, v)
		}
	}
	if messages < 5 {
		t.Errorf("%d messages", messages)
	}
}

// Damage found by a query is an error with its own code, and is counted.
func TestSelectReportsCorruption(t *testing.T) {
	dir := t.TempDir()
	n := startNode(t, dir, tsdb.Options{BlockDuration: 50 * time.Millisecond, CloseDelay: time.Millisecond, MaintainEvery: time.Millisecond})
	write(t, n, "acme", series("cpu", nil, sample(time.Now().UnixMilli(), 1)))
	testutil.Eventually(t, 10*time.Second, func() bool { return n.metric("storaged_segments", nil) == 1 }, "a segment")
	paths, err := filepath.Glob(filepath.Join(dir, "metrics", "segments", "*.seg"))
	if err != nil || len(paths) != 1 {
		t.Fatal(paths, err)
	}
	f, err := os.OpenFile(paths[0], os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.WriteAt([]byte("damage"), 30); err != nil {
		t.Fatal(err)
	}
	if got, _, err := selectAll(t, n, everything("acme")); status.Code(err) != codes.DataLoss || len(got) != 0 {
		t.Errorf("got %v, %v, want DataLoss", got, err)
	}
	if got := n.metric("storaged_corrupt_total", map[string]string{"kind": "chunk"}); got != 1 {
		t.Errorf("%v corrupt chunks counted, want 1", got)
	}
}

// brokenEngine is one whose log can no longer be synced.
type brokenEngine struct{ engine }

func (brokenEngine) Append(context.Context, string, []tsdb.Series) (tsdb.Appended, error) {
	return tsdb.Appended{}, fmt.Errorf("%w: sync: input/output error", tsdb.ErrFailed)
}

func (brokenEngine) Stats() tsdb.Stats { return tsdb.Stats{} }

// When the engine has failed for good, the write is not acknowledged, and storaged
// ends with an error so that it is restarted and recovers from disk.
func TestExitsWhenTheEngineFails(t *testing.T) {
	addr := freeAddr(t)
	done := make(chan error, 1)
	go func() {
		env := service.Env{Log: slog.New(slog.DiscardHandler), Registry: prometheus.NewRegistry()}
		done <- serve(ctx(t), env, addr, brokenEngine{})
	}()
	_, err := dial(t, addr).Write(ctx(t), &storagev1.WriteRequest{Batch: &metricsv1.MetricBatch{TenantId: "acme"}})
	if code := status.Code(err); code != codes.Unavailable { // which the worker retries
		t.Errorf("Write: %v, want Unavailable", err)
	}
	if err := <-done; !errors.Is(err, tsdb.ErrFailed) {
		t.Errorf("serve returned %v, want ErrFailed", err)
	}
}
