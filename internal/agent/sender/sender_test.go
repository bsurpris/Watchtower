package sender

import (
	"bytes"
	"context"
	"encoding/json"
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
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"

	"watchtower/internal/agent/metrics"
	"watchtower/internal/agent/queue"
	"watchtower/internal/backoff"
	"watchtower/internal/clock"
	"watchtower/internal/testutil"
	telemetryv1 "watchtower/proto/telemetry/v1"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m, testutil.LeakOptions()...) }

// ---- fakes and helpers ------------------------------------------------------

type call struct {
	batchID     string
	auth        []string
	hasDeadline bool
	timeout     time.Duration
}

// fakeClient answers Write from a script and records every call.
type fakeClient struct {
	mu     sync.Mutex
	calls  []call
	script func(n int, ctx context.Context, req *telemetryv1.WriteRequest) (*telemetryv1.WriteResponse, error)
}

func (f *fakeClient) Write(ctx context.Context, in *telemetryv1.WriteRequest, _ ...grpc.CallOption) (*telemetryv1.WriteResponse, error) {
	md, _ := metadata.FromOutgoingContext(ctx)
	c := call{batchID: in.BatchId, auth: md.Get("authorization")}
	if dl, ok := ctx.Deadline(); ok {
		c.hasDeadline, c.timeout = true, time.Until(dl)
	}
	f.mu.Lock()
	f.calls = append(f.calls, c)
	n := len(f.calls)
	f.mu.Unlock()
	return f.script(n, ctx, in)
}

func (f *fakeClient) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

func (f *fakeClient) ids() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for _, c := range f.calls {
		out = append(out, c.batchID)
	}
	return out
}

func okScript(int, context.Context, *telemetryv1.WriteRequest) (*telemetryv1.WriteResponse, error) {
	return &telemetryv1.WriteResponse{}, nil
}

func failWith(err error) func(int, context.Context, *telemetryv1.WriteRequest) (*telemetryv1.WriteResponse, error) {
	return func(int, context.Context, *telemetryv1.WriteRequest) (*telemetryv1.WriteResponse, error) {
		return nil, err
	}
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

type rig struct {
	t      *testing.T
	reg    *prometheus.Registry
	m      *metrics.Metrics
	q      *queue.Memory
	fake   *clock.Fake
	client *fakeClient
	logs   *syncBuffer
	cfg    Config
}

func newRig(t *testing.T, script func(int, context.Context, *telemetryv1.WriteRequest) (*telemetryv1.WriteResponse, error)) *rig {
	t.Helper()
	reg := prometheus.NewRegistry()
	m := metrics.New(reg)
	r := &rig{
		t: t, reg: reg, m: m,
		q:      queue.NewMemory(1000, 1<<30, m),
		fake:   clock.NewFake(time.Unix(1_700_000_000, 0)),
		client: &fakeClient{script: script},
		logs:   &syncBuffer{},
	}
	r.cfg = Config{
		Client:      r.client,
		Queue:       r.q,
		Metrics:     m,
		Backoff:     &backoff.Backoff{Base: 100 * time.Millisecond, Cap: 30 * time.Second, Rand: func() float64 { return 0.5 }},
		APIKey:      "secret-key",
		Compression: CompressionNone,
		SendTimeout: 5 * time.Second,
		Clock:       r.fake,
		Logger:      slog.New(slog.NewJSONHandler(r.logs, nil)),
	}
	return r
}

func (r *rig) push(id string, samples, logs int) *queue.Batch {
	req := &telemetryv1.WriteRequest{BatchId: id}
	if samples > 0 {
		s := &telemetryv1.Series{Labels: map[string]string{"__name__": "m"}}
		for i := 0; i < samples; i++ {
			s.Samples = append(s.Samples, &telemetryv1.Sample{TsMs: int64(i)})
		}
		req.Series = []*telemetryv1.Series{s}
	}
	for i := 0; i < logs; i++ {
		req.Logs = append(req.Logs, &telemetryv1.LogLine{Line: "x"})
	}
	b := queue.NewBatch(req)
	r.q.Push(b)
	return b
}

// start runs the sender. The returned function cancels it and waits for Run.
func (r *rig) start() (done <-chan struct{}, stop func()) {
	r.t.Helper()
	s, err := New(r.cfg)
	if err != nil {
		r.t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	d := make(chan struct{})
	go func() { s.Run(ctx); close(d) }()
	stop = func() {
		cancel()
		select {
		case <-d:
		case <-time.After(10 * time.Second):
			r.t.Error("sender did not stop")
		}
	}
	r.t.Cleanup(stop)
	return d, stop
}

func (r *rig) wait(d <-chan struct{}) {
	r.t.Helper()
	select {
	case <-d:
	case <-time.After(10 * time.Second):
		r.t.Fatal("sender did not finish")
	}
}

func (r *rig) sum(name string, labels map[string]string) float64 {
	return testutil.Sum(r.reg, name, labels)
}

func (r *rig) waitForWaiter() {
	r.t.Helper()
	testutil.Eventually(r.t, 10*time.Second, func() bool { return r.fake.Waiters() == 1 }, "sender should be waiting to retry")
}

func (r *rig) waitForCalls(n int) {
	r.t.Helper()
	testutil.Eventually(r.t, 10*time.Second, func() bool { return r.client.count() >= n }, fmt.Sprintf("want %d calls", n))
}

// ---- delivery ---------------------------------------------------------------

func TestDeliversAndCountsAndSendsTheKey(t *testing.T) {
	r := newRig(t, func(int, context.Context, *telemetryv1.WriteRequest) (*telemetryv1.WriteResponse, error) {
		return &telemetryv1.WriteResponse{AcceptedSamples: 3, RejectedSamples: 2, RejectedLogs: 1}, nil
	})
	r.push("b1", 5, 1)
	r.q.Close()
	done, _ := r.start()
	r.wait(done)

	if r.sum("agent_batches_sent_total", nil) != 1 ||
		r.sum("agent_sent_items_total", map[string]string{"kind": "sample"}) != 5 ||
		r.sum("agent_sent_items_total", map[string]string{"kind": "log"}) != 1 {
		t.Error("delivery not counted")
	}
	if r.sum("agent_send_attempts_total", map[string]string{"code": "OK"}) != 1 || r.sum("agent_send_duration_seconds", nil) != 1 {
		t.Error("attempt not counted")
	}
	if r.sum("agent_rejected_items_total", map[string]string{"kind": "sample"}) != 2 ||
		r.sum("agent_rejected_items_total", map[string]string{"kind": "log"}) != 1 {
		t.Error("rejected items from the response not counted")
	}
	if !strings.Contains(r.logs.String(), "rejected some items") {
		t.Error("rejections should be logged")
	}
	c := r.client.calls[0]
	if len(c.auth) != 1 || c.auth[0] != "Bearer secret-key" {
		t.Errorf("authorization = %v", c.auth)
	}
	if !c.hasDeadline || c.timeout > 5*time.Second || c.timeout < 4*time.Second {
		t.Errorf("attempt timeout = %v (has deadline %v), want about 5s", c.timeout, c.hasDeadline)
	}
	if strings.Contains(r.logs.String(), "secret-key") {
		t.Error("the API key was logged")
	}
}

func TestBatchesAreSentInOrderByOneWorker(t *testing.T) {
	r := newRig(t, okScript)
	for i := 0; i < 20; i++ {
		r.push(fmt.Sprintf("b%02d", i), 1, 0)
	}
	r.q.Close()
	done, _ := r.start()
	r.wait(done)

	ids := r.client.ids()
	for i, id := range ids {
		if id != fmt.Sprintf("b%02d", i) {
			t.Fatalf("order = %v", ids)
		}
	}
}

func TestSeveralWorkersSendInParallel(t *testing.T) {
	const workers = 3
	var arrived sync.WaitGroup
	arrived.Add(workers)
	release := make(chan struct{})
	r := newRig(t, func(n int, ctx context.Context, _ *telemetryv1.WriteRequest) (*telemetryv1.WriteResponse, error) {
		if n <= workers {
			arrived.Done()
			<-release // every worker must be inside Write at once to get past this
		}
		return &telemetryv1.WriteResponse{}, nil
	})
	r.cfg.Workers = workers
	for i := 0; i < 9; i++ {
		r.push(fmt.Sprint(i), 1, 0)
	}
	r.q.Close()
	done, _ := r.start()

	arrivedCh := make(chan struct{})
	go func() { arrived.Wait(); close(arrivedCh) }()
	select {
	case <-arrivedCh:
	case <-time.After(10 * time.Second):
		t.Fatal("workers did not send concurrently")
	}
	close(release)
	r.wait(done)
	if r.client.count() != 9 {
		t.Errorf("%d calls, want 9", r.client.count())
	}
}

// ---- retries ----------------------------------------------------------------

func TestRetriesWithTheSameBatchIDAndBackoffThenSucceeds(t *testing.T) {
	r := newRig(t, func(n int, _ context.Context, _ *telemetryv1.WriteRequest) (*telemetryv1.WriteResponse, error) {
		if n <= 2 {
			return nil, status.Error(codes.Unavailable, "ingest down")
		}
		return &telemetryv1.WriteResponse{}, nil
	})
	r.push("only", 4, 0)
	r.q.Close()
	done, _ := r.start()

	// Rand is fixed at 0.5, so the waits are half of 100ms and then half of 200ms.
	r.waitForWaiter()
	r.fake.Advance(49 * time.Millisecond)
	if r.fake.Waiters() != 1 || r.client.count() != 1 {
		t.Fatal("retried before the backoff elapsed")
	}
	r.fake.Advance(time.Millisecond)
	r.waitForCalls(2)

	r.waitForWaiter()
	r.fake.Advance(99 * time.Millisecond)
	if r.fake.Waiters() != 1 || r.client.count() != 2 {
		t.Fatal("second backoff should double")
	}
	r.fake.Advance(time.Millisecond)
	r.wait(done)

	if got := r.client.ids(); fmt.Sprint(got) != "[only only only]" {
		t.Errorf("batch ids = %v; a retry must reuse the batch_id", got)
	}
	if r.sum("agent_retries_total", map[string]string{"code": "Unavailable"}) != 2 {
		t.Error("retries not counted")
	}
	if r.sum("agent_send_attempts_total", map[string]string{"code": "Unavailable"}) != 2 ||
		r.sum("agent_send_attempts_total", map[string]string{"code": "OK"}) != 1 {
		t.Error("attempts not counted by code")
	}
	if r.sum("agent_dropped_batches_total", nil) != 0 {
		t.Error("a batch that eventually succeeds must not count as dropped")
	}
	if r.sum("agent_sent_items_total", map[string]string{"kind": "sample"}) != 4 {
		t.Error("items counted as sent more or less than once")
	}
}

func TestWaitsForTheLongerOfBackoffAndRetryInfo(t *testing.T) {
	tests := []struct {
		name      string
		rnd       float64
		retryInfo time.Duration
		wantWait  time.Duration
	}{
		{"RetryInfo is longer", 0.5, 2 * time.Second, 2 * time.Second},
		{"backoff is longer", 0.9, 10 * time.Millisecond, 90 * time.Millisecond}, // ceiling 100ms
		{"no backoff at all", 0, 750 * time.Millisecond, 750 * time.Millisecond},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := newRig(t, func(n int, _ context.Context, _ *telemetryv1.WriteRequest) (*telemetryv1.WriteResponse, error) {
				if n == 1 {
					return nil, withRetryInfo(t, tt.retryInfo)
				}
				return &telemetryv1.WriteResponse{}, nil
			})
			r.cfg.Backoff.Rand = func() float64 { return tt.rnd }
			r.push("b", 1, 0)
			r.q.Close()
			done, _ := r.start()

			r.waitForWaiter()
			r.fake.Advance(tt.wantWait - time.Millisecond)
			if r.fake.Waiters() != 1 || r.client.count() != 1 {
				t.Fatalf("retried before %v", tt.wantWait)
			}
			r.fake.Advance(time.Millisecond)
			r.wait(done)
			if r.sum("agent_retries_total", map[string]string{"code": "ResourceExhausted"}) != 1 {
				t.Error("throttling retry not counted")
			}
		})
	}
}

func TestAttemptTimeoutIsRetriedAsDeadlineExceeded(t *testing.T) {
	r := newRig(t, func(n int, ctx context.Context, _ *telemetryv1.WriteRequest) (*telemetryv1.WriteResponse, error) {
		if n == 1 {
			<-ctx.Done() // ingest never answers
			return nil, status.FromContextError(ctx.Err()).Err()
		}
		return &telemetryv1.WriteResponse{}, nil
	})
	r.cfg.SendTimeout = 20 * time.Millisecond
	r.cfg.Backoff.Rand = func() float64 { return 0 } // retry at once
	r.push("slow", 1, 0)
	r.q.Close()
	done, _ := r.start()
	r.wait(done)

	if r.sum("agent_retries_total", map[string]string{"code": "DeadlineExceeded"}) != 1 {
		t.Error("an attempt timeout must be retried")
	}
	if r.sum("agent_batches_sent_total", nil) != 1 || r.sum("agent_dropped_batches_total", nil) != 0 {
		t.Error("batch should have been delivered on the retry")
	}
}

// ---- drops ------------------------------------------------------------------

func TestDropsNonRetryableFailuresWithAReasonAndMovesOn(t *testing.T) {
	tests := []struct {
		name   string
		err    error
		reason string
		level  string
	}{
		{"invalid", status.Error(codes.InvalidArgument, "batch has too many series"), "invalid", "WARN"},
		{"too large", status.Error(codes.ResourceExhausted, "message larger than max"), "too_large", "WARN"},
		{"unauthenticated", status.Error(codes.Unauthenticated, "unknown API key"), "auth", "ERROR"},
		{"permission denied", status.Error(codes.PermissionDenied, "tenant mismatch"), "auth", "ERROR"},
		{"internal", status.Error(codes.Internal, "boom"), "internal", "WARN"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := newRig(t, func(n int, _ context.Context, _ *telemetryv1.WriteRequest) (*telemetryv1.WriteResponse, error) {
				if n == 1 {
					return nil, tt.err
				}
				return &telemetryv1.WriteResponse{}, nil
			})
			r.push("bad", 7, 2)
			r.push("good", 1, 0)
			r.q.Close()
			done, _ := r.start()
			r.wait(done)

			if r.client.count() != 2 {
				t.Errorf("%d calls; the bad batch must not be retried and the next must still go out", r.client.count())
			}
			if r.sum("agent_dropped_batches_total", map[string]string{"reason": tt.reason}) != 1 ||
				r.sum("agent_dropped_items_total", map[string]string{"kind": "sample", "reason": tt.reason}) != 7 ||
				r.sum("agent_dropped_items_total", map[string]string{"kind": "log", "reason": tt.reason}) != 2 {
				t.Errorf("drop not counted under reason %q", tt.reason)
			}
			if r.sum("agent_retries_total", nil) != 0 {
				t.Error("a drop is not a retry")
			}
			if r.sum("agent_batches_sent_total", nil) != 1 {
				t.Error("the following batch was not delivered")
			}

			var rec map[string]any
			if err := json.Unmarshal([]byte(strings.Split(strings.TrimSpace(r.logs.String()), "\n")[0]), &rec); err != nil {
				t.Fatalf("log line: %v", err)
			}
			if rec["level"] != tt.level || rec["reason"] != tt.reason || rec["batch_id"] != "bad" {
				t.Errorf("log = %v, want level %s reason %s", rec, tt.level, tt.reason)
			}
			if strings.Contains(r.logs.String(), "secret-key") {
				t.Error("the API key was logged")
			}
		})
	}
}

func TestRepeatedDropsAreLoggedOncePerInterval(t *testing.T) {
	r := newRig(t, failWith(status.Error(codes.Unauthenticated, "unknown API key")))
	for i := 0; i < 50; i++ {
		r.push(fmt.Sprint(i), 1, 0)
	}
	r.q.Close()
	done, _ := r.start()
	r.wait(done)

	if n := strings.Count(r.logs.String(), "dropped batch"); n != 1 {
		t.Errorf("%d log lines for 50 identical drops, want 1", n)
	}
	if r.sum("agent_dropped_batches_total", map[string]string{"reason": "auth"}) != 50 {
		t.Error("every drop must still be counted")
	}
}

// ---- shutdown ---------------------------------------------------------------

func TestShutdownDuringBackoffHandsBackTheBatch(t *testing.T) {
	r := newRig(t, failWith(status.Error(codes.Unavailable, "down")))
	var mu sync.Mutex
	var left []*queue.Batch
	r.cfg.OnLeftover = func(b *queue.Batch) { mu.Lock(); left = append(left, b); mu.Unlock() }
	b := r.push("held", 3, 1)
	done, stop := r.start()

	r.waitForWaiter()
	stop()
	r.wait(done)

	mu.Lock()
	defer mu.Unlock()
	if len(left) != 1 || left[0] != b {
		t.Fatalf("leftover = %v, want the in-flight batch", left)
	}
	if r.sum("agent_dropped_batches_total", nil) != 0 {
		t.Error("the sender must leave accounting of a leftover to OnLeftover")
	}
}

func TestShutdownCancelsAnInFlightCallAndIsNotADropForCanceled(t *testing.T) {
	r := newRig(t, func(_ int, ctx context.Context, _ *telemetryv1.WriteRequest) (*telemetryv1.WriteResponse, error) {
		<-ctx.Done()
		return nil, status.FromContextError(ctx.Err()).Err() // gRPC reports Canceled
	})
	r.push("inflight", 6, 2)
	done, stop := r.start()
	r.waitForCalls(1)
	stop()
	r.wait(done)

	// Default OnLeftover: counted once, as a shutdown drop, not as "canceled".
	if r.sum("agent_dropped_batches_total", map[string]string{"reason": "shutdown"}) != 1 ||
		r.sum("agent_dropped_items_total", map[string]string{"kind": "sample", "reason": "shutdown"}) != 6 ||
		r.sum("agent_dropped_items_total", map[string]string{"kind": "log", "reason": "shutdown"}) != 2 {
		t.Error("interrupted batch not counted as a shutdown drop")
	}
	if r.sum("agent_dropped_batches_total", map[string]string{"reason": "canceled"}) != 0 {
		t.Error("a shutdown cancel must not look like a server-side Canceled")
	}
	if r.sum("agent_retries_total", nil) != 0 {
		t.Error("no retry after shutdown")
	}
}

func TestRunReturnsOnceTheQueueIsClosedAndDrained(t *testing.T) {
	r := newRig(t, okScript)
	for i := 0; i < 5; i++ {
		r.push(fmt.Sprint(i), 1, 0)
	}
	r.q.Close()
	done, _ := r.start()
	r.wait(done)
	if r.q.Len() != 0 || r.client.count() != 5 {
		t.Errorf("queue %d, calls %d", r.q.Len(), r.client.count())
	}
}

func TestUnknownCompressionIsRejected(t *testing.T) {
	r := newRig(t, okScript)
	r.cfg.Compression = "lz4"
	if _, err := New(r.cfg); err == nil || !strings.Contains(err.Error(), "lz4") {
		t.Errorf("err = %v", err)
	}
}

// ---- compression over a real gRPC connection --------------------------------

type payloadStat struct {
	compression string
	length      int
	compressed  int
}

type captureHandler struct {
	mu    sync.Mutex
	stats []payloadStat
	enc   string
}

func (h *captureHandler) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context { return ctx }
func (h *captureHandler) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}
func (h *captureHandler) HandleConn(context.Context, stats.ConnStats) {}
func (h *captureHandler) HandleRPC(_ context.Context, s stats.RPCStats) {
	h.mu.Lock()
	defer h.mu.Unlock()
	switch v := s.(type) {
	case *stats.InHeader:
		h.enc = v.Compression
	case *stats.InPayload:
		h.stats = append(h.stats, payloadStat{compression: h.enc, length: v.Length, compressed: v.CompressedLength})
	}
}

type countingServer struct {
	telemetryv1.UnimplementedIngestServer
	mu    sync.Mutex
	items int
}

func (s *countingServer) Write(_ context.Context, req *telemetryv1.WriteRequest) (*telemetryv1.WriteResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := len(req.Logs)
	for _, series := range req.Series {
		n += len(series.Samples)
	}
	s.items += n
	return &telemetryv1.WriteResponse{AcceptedSamples: int64(n)}, nil
}

func TestEveryCompressionModeWorksEndToEnd(t *testing.T) {
	for _, mode := range []string{CompressionNone, CompressionGzip, CompressionZstd} {
		t.Run(mode, func(t *testing.T) {
			capture := &captureHandler{}
			srv := &countingServer{}
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			g := grpc.NewServer(grpc.StatsHandler(capture))
			telemetryv1.RegisterIngestServer(g, srv)
			go func() { _ = g.Serve(lis) }()
			t.Cleanup(g.Stop)

			conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = conn.Close() })

			r := newRig(t, okScript)
			r.cfg.Client = telemetryv1.NewIngestClient(conn)
			r.cfg.Compression = mode
			r.cfg.APIKey = ""
			// Shaped like real telemetry: many series sharing label names and values,
			// with regular timestamps. (A bare run of incrementing numbers gives
			// zstd's fast matcher nothing to find and is stored uncompressed.)
			req := &telemetryv1.WriteRequest{BatchId: "big"}
			for s := 0; s < 100; s++ {
				series := &telemetryv1.Series{Labels: map[string]string{
					"__name__": "http_request_duration_seconds", "host": fmt.Sprintf("web-%02d", s%10),
					"route": "/api/v1/orders", "method": "GET", "dc": "us-east-1",
				}}
				for i := 0; i < 20; i++ {
					series.Samples = append(series.Samples, &telemetryv1.Sample{
						TsMs: 1_700_000_000_000 + int64(i)*10_000, Value: float64(s*i%97) / 7,
					})
				}
				req.Series = append(req.Series, series)
			}
			r.q.Push(queue.NewBatch(req))
			r.q.Close()
			done, _ := r.start()
			r.wait(done)

			srv.mu.Lock()
			if srv.items != 2000 {
				t.Errorf("server received %d items, want 2000 (the payload must survive compression intact)", srv.items)
			}
			srv.mu.Unlock()

			capture.mu.Lock()
			defer capture.mu.Unlock()
			if len(capture.stats) != 1 {
				t.Fatalf("%d payloads captured", len(capture.stats))
			}
			p := capture.stats[0]
			wantEnc := mode
			if mode == CompressionNone {
				wantEnc = ""
			}
			if p.compression != wantEnc {
				t.Errorf("grpc-encoding = %q, want %q", p.compression, wantEnc)
			}
			if mode == CompressionNone && p.compressed != p.length {
				t.Errorf("uncompressed payload: wire %d vs length %d", p.compressed, p.length)
			}
			if mode != CompressionNone && p.compressed*2 > p.length {
				t.Errorf("%s should at least halve realistic telemetry: wire %d, length %d", mode, p.compressed, p.length)
			}
		})
	}
}
