package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/goleak"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	reflectionpb "google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/grpc/status"

	"watchtower/internal/clock"
	"watchtower/internal/ingest/auth"
	"watchtower/internal/ingest/sink"
	"watchtower/internal/ingest/validate"
	"watchtower/internal/testutil"
	telemetryv1 "watchtower/proto/telemetry/v1"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m, testutil.LeakOptions()...) }

const (
	keyAcme  = "key-acme"
	keySmall = "key-small"

	maxItems = 100
)

var testStart = time.Unix(1_700_000_000, 0)

func tenantsYAML() []byte {
	return []byte(fmt.Sprintf(`tenants:
  %s:
    id: acme
    samples_per_sec: 100000
    burst: 100000
  %s:
    id: small
    samples_per_sec: 10
    burst: 100
`, auth.HashKey(keyAcme), auth.HashKey(keySmall)))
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

type env struct {
	t      *testing.T
	srv    *Server
	ms     *sink.MemorySink
	fake   *clock.Fake
	reg    *prometheus.Registry
	logs   *syncBuffer
	conn   *grpc.ClientConn
	client telemetryv1.IngestClient

	grpcAddr, httpAddr string

	cancel   context.CancelFunc
	done     chan error
	waitOnce sync.Once
	runErr   error
}

func newEnv(t *testing.T, mutate ...func(*Options)) *env {
	t.Helper()
	fake := clock.NewFake(testStart)
	ms := sink.NewMemory(sink.MemoryOptions{Clock: fake, TrackBatchIDs: true})
	store, err := auth.Parse(tenantsYAML(), maxItems)
	if err != nil {
		t.Fatal(err)
	}
	lim := validate.DefaultLimits()
	lim.MaxItemsPerRequest = maxItems

	logs := &syncBuffer{}
	opts := Options{
		Auth:          store,
		Sink:          ms,
		Limits:        lim,
		Clock:         fake,
		Logger:        slog.New(slog.NewJSONHandler(logs, nil)),
		ShutdownGrace: 5 * time.Second,
		DebugSink:     ms.DebugHandler(),
		Registry:      prometheus.NewRegistry(),
	}
	for _, f := range mutate {
		f(&opts)
	}

	grpcLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	httpLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := New(opts)
	ctx, cancel := context.WithCancel(context.Background())
	e := &env{
		t: t, srv: srv, ms: ms, fake: fake, reg: srv.Registry(), logs: logs,
		grpcAddr: grpcLis.Addr().String(), httpAddr: httpLis.Addr().String(),
		cancel: cancel, done: make(chan error, 1),
	}
	go func() { e.done <- srv.Run(ctx, grpcLis, httpLis) }()

	e.conn, err = grpc.NewClient(e.grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	e.client = telemetryv1.NewIngestClient(e.conn)
	t.Cleanup(func() {
		_ = e.conn.Close()
		e.stop()
	})
	return e
}

// stop shuts the server down and waits for Run to return.
func (e *env) stop() error {
	e.cancel()
	e.waitOnce.Do(func() {
		select {
		case e.runErr = <-e.done:
		case <-time.After(20 * time.Second):
			e.t.Error("server did not stop")
		}
	})
	return e.runErr
}

func (e *env) ctx(key string) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	e.t.Cleanup(cancel)
	if key != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+key)
	}
	return ctx
}

func (e *env) write(key string, req *telemetryv1.WriteRequest) (*telemetryv1.WriteResponse, error) {
	return e.client.Write(e.ctx(key), req)
}

func (e *env) batch(id string, samples, logs int) *telemetryv1.WriteRequest {
	now := e.fake.Now().UnixMilli()
	req := &telemetryv1.WriteRequest{BatchId: id}
	if samples > 0 {
		s := &telemetryv1.Series{Labels: map[string]string{validate.NameLabel: "m", "host": "h"}}
		for i := 0; i < samples; i++ {
			s.Samples = append(s.Samples, &telemetryv1.Sample{TsMs: now, Value: float64(i)})
		}
		req.Series = []*telemetryv1.Series{s}
	}
	for i := 0; i < logs; i++ {
		req.Logs = append(req.Logs, &telemetryv1.LogLine{TsMs: now, Labels: map[string]string{"source": "/x"}, Line: "hello"})
	}
	return req
}

func (e *env) metric(name string, labels map[string]string) float64 {
	return testutil.Sum(e.reg, name, labels)
}

func mustCode(t *testing.T, err error, want codes.Code) *status.Status {
	t.Helper()
	if got := status.Code(err); got != want {
		t.Fatalf("code = %v, want %v (err: %v)", got, want, err)
	}
	st, _ := status.FromError(err)
	return st
}

func TestWriteHappyPath(t *testing.T) {
	e := newEnv(t)

	resp, err := e.write(keyAcme, e.batch("b1", 3, 2))
	if err != nil {
		t.Fatal(err)
	}
	if resp.AcceptedSamples != 3 || resp.AcceptedLogs != 2 || resp.RejectedSamples != 0 || resp.Duplicate {
		t.Errorf("resp = %v", resp)
	}
	if got := e.ms.Stats("acme"); got != (sink.Stats{Batches: 1, Samples: 3, Logs: 2}) {
		t.Errorf("sink stats = %+v", got)
	}

	if v := e.metric("ingest_requests_total", map[string]string{"tenant": "acme", "code": "OK"}); v != 1 {
		t.Errorf("requests_total = %v", v)
	}
	if v := e.metric("ingest_accepted_items_total", map[string]string{"tenant": "acme", "kind": "sample"}); v != 3 {
		t.Errorf("accepted samples = %v", v)
	}
	if v := e.metric("ingest_accepted_items_total", map[string]string{"tenant": "acme", "kind": "log"}); v != 2 {
		t.Errorf("accepted logs = %v", v)
	}
	for _, h := range []string{"ingest_request_duration_seconds", "ingest_request_bytes", "ingest_produce_duration_seconds"} {
		if e.metric(h, nil) != 1 {
			t.Errorf("%s should have one observation", h)
		}
	}

	// The logging interceptor sees the tenant, which only the auth interceptor
	// knows, plus the batch counts that the handler fills in.
	var found bool
	for _, line := range strings.Split(strings.TrimSpace(e.logs.String()), "\n") {
		var rec map[string]any
		if json.Unmarshal([]byte(line), &rec) != nil || rec["msg"] != "write" {
			continue
		}
		found = true
		if rec["tenant"] != "acme" || rec["batch_id"] != "b1" || rec["code"] != "OK" || rec["samples"] != float64(3) || rec["logs"] != float64(2) {
			t.Errorf("log record = %v", rec)
		}
	}
	if !found {
		t.Error("no write log line")
	}
}

func TestAuthFailures(t *testing.T) {
	e := newEnv(t)

	for name, key := range map[string]string{"no key": "", "wrong key": "nope"} {
		_, err := e.write(key, e.batch("b", 1, 0))
		mustCode(t, err, codes.Unauthenticated)
		_ = name
	}
	if e.ms.Total().Batches != 0 {
		t.Error("unauthenticated request reached the sink")
	}
	if v := e.metric("ingest_requests_total", map[string]string{"tenant": "unknown", "code": "Unauthenticated"}); v != 2 {
		t.Errorf("unauthenticated count = %v, want 2", v)
	}
}

func TestTenantIDMismatchIsPermissionDenied(t *testing.T) {
	e := newEnv(t)

	req := e.batch("b", 1, 0)
	req.TenantId = "small"
	_, err := e.write(keyAcme, req)
	mustCode(t, err, codes.PermissionDenied)

	req.TenantId = "acme" // matching is fine
	if _, err := e.write(keyAcme, req); err != nil {
		t.Fatal(err)
	}
}

func TestRequestLevelRejectionsCostNoTokens(t *testing.T) {
	e := newEnv(t)

	_, err := e.write(keySmall, e.batch("", 1, 0))
	mustCode(t, err, codes.InvalidArgument)
	_, err = e.write(keySmall, e.batch(strings.Repeat("x", 65), 1, 0))
	mustCode(t, err, codes.InvalidArgument)
	_, err = e.write(keySmall, e.batch("big", maxItems+1, 0))
	mustCode(t, err, codes.InvalidArgument)

	// None of that touched the bucket, so a full-size request still fits.
	if _, err := e.write(keySmall, e.batch("full", maxItems, 0)); err != nil {
		t.Fatalf("full burst after rejected requests: %v", err)
	}
}

func TestThrottleReturnsRetryInfoAndRecovers(t *testing.T) {
	e := newEnv(t)

	if _, err := e.write(keySmall, e.batch("b1", maxItems, 0)); err != nil {
		t.Fatal(err)
	}
	_, err := e.write(keySmall, e.batch("b2", 50, 0))
	st := mustCode(t, err, codes.ResourceExhausted)

	var delay time.Duration
	for _, d := range st.Details() {
		if ri, ok := d.(*errdetails.RetryInfo); ok {
			delay = ri.RetryDelay.AsDuration()
		}
	}
	// 50 items at 10 per second refill in 5 seconds.
	if delay < 4900*time.Millisecond || delay > 5100*time.Millisecond {
		t.Fatalf("RetryInfo delay = %v, want about 5s", delay)
	}
	if e.ms.Stats("small").Batches != 1 {
		t.Error("a throttled request reached the sink")
	}
	if v := e.metric("ingest_throttled_requests_total", map[string]string{"tenant": "small"}); v != 1 {
		t.Errorf("throttled requests = %v", v)
	}
	if v := e.metric("ingest_throttled_items_total", map[string]string{"tenant": "small"}); v != 50 {
		t.Errorf("throttled items = %v", v)
	}

	// Another tenant is unaffected while small is throttled.
	if _, err := e.write(keyAcme, e.batch("a1", maxItems, 0)); err != nil {
		t.Errorf("acme was affected by small's throttling: %v", err)
	}

	// The advertised delay is exact: waiting that long lets the same request in.
	e.fake.Advance(delay)
	if _, err := e.write(keySmall, e.batch("b2", 50, 0)); err != nil {
		t.Errorf("after waiting the advised delay: %v", err)
	}
}

func TestCostAboveBurstIsInvalidArgumentNotRetryable(t *testing.T) {
	// Config loading forbids burst < max_items_per_request, so this setup is
	// built by hand (the tenants are loaded against a smaller limit than the
	// server enforces) to check the handler's own defence.
	store, err := auth.Parse(tenantsYAML(), 10)
	if err != nil {
		t.Fatal(err)
	}
	e := newEnv(t, func(o *Options) {
		o.Auth = store
		o.Limits.MaxItemsPerRequest = 1000
	})

	// small's burst is 100, so 101 items can never be admitted.
	_, err = e.write(keySmall, e.batch("huge", 101, 0))
	st := mustCode(t, err, codes.InvalidArgument)
	if len(st.Details()) != 0 {
		t.Error("InvalidArgument must not carry RetryInfo")
	}
}

func TestItemRejectionsAreCountedAndTheRestAccepted(t *testing.T) {
	e := newEnv(t)

	req := e.batch("b1", 2, 1)
	req.Series = append(req.Series,
		&telemetryv1.Series{Labels: map[string]string{"no": "name"}, Samples: []*telemetryv1.Sample{{TsMs: e.fake.Now().UnixMilli()}}},
		&telemetryv1.Series{Labels: map[string]string{validate.NameLabel: "old"}, Samples: []*telemetryv1.Sample{{TsMs: e.fake.Now().Add(-3 * time.Hour).UnixMilli()}}},
	)
	req.Logs = append(req.Logs, &telemetryv1.LogLine{TsMs: e.fake.Now().Add(time.Hour).UnixMilli(), Line: "from the future"})

	resp, err := e.write(keyAcme, req)
	if err != nil {
		t.Fatal(err)
	}
	if resp.AcceptedSamples != 2 || resp.RejectedSamples != 2 || resp.AcceptedLogs != 1 || resp.RejectedLogs != 1 {
		t.Errorf("resp = %v", resp)
	}
	if got := e.ms.Stats("acme"); got.Samples != 2 || got.Logs != 1 {
		t.Errorf("the sink must get only valid items, got %+v", got)
	}
	for reason, want := range map[string]float64{"missing_name": 1, "timestamp_too_old": 1} {
		if v := e.metric("ingest_rejected_items_total", map[string]string{"tenant": "acme", "kind": "sample", "reason": reason}); v != want {
			t.Errorf("rejected sample %s = %v, want %v", reason, v, want)
		}
	}
	if v := e.metric("ingest_rejected_items_total", map[string]string{"kind": "log", "reason": "timestamp_too_new"}); v != 1 {
		t.Errorf("rejected log too_new = %v", v)
	}
}

func TestAllItemsRejectedIsOKWithZeroAccepted(t *testing.T) {
	e := newEnv(t)

	req := &telemetryv1.WriteRequest{BatchId: "bad", Series: []*telemetryv1.Series{
		{Labels: map[string]string{"x": "y"}, Samples: []*telemetryv1.Sample{{TsMs: e.fake.Now().UnixMilli()}}},
	}}
	resp, err := e.write(keyAcme, req)
	if err != nil {
		t.Fatalf("all-rejected must be OK so the agent does not retry: %v", err)
	}
	if resp.AcceptedSamples != 0 || resp.RejectedSamples != 1 {
		t.Errorf("resp = %v", resp)
	}
	if e.ms.Total().Batches != 0 {
		t.Error("nothing valid, so nothing should be produced")
	}
}

func TestDuplicateBatchIsNotProducedTwice(t *testing.T) {
	e := newEnv(t)

	if _, err := e.write(keyAcme, e.batch("same", 3, 0)); err != nil {
		t.Fatal(err)
	}
	resp, err := e.write(keyAcme, e.batch("same", 3, 0))
	if err != nil {
		t.Fatal(err)
	}
	if !resp.Duplicate || resp.AcceptedSamples != 0 {
		t.Errorf("resp = %v, want duplicate with nothing accepted", resp)
	}
	if got := e.ms.BatchIDCounts("acme")["same"]; got != 1 {
		t.Errorf("batch produced %d times, want 1", got)
	}
	if v := e.metric("ingest_dedup_hits_total", map[string]string{"tenant": "acme"}); v != 1 {
		t.Errorf("dedup hits = %v", v)
	}

	// The same ID from another tenant is a different batch.
	if resp, err := e.write(keySmall, e.batch("same", 3, 0)); err != nil || resp.Duplicate {
		t.Errorf("other tenant: resp %v err %v", resp, err)
	}
}

func TestSinkFailureIsUnavailableRefundedAndNotRemembered(t *testing.T) {
	e := newEnv(t)
	e.ms.SetDown(true)

	_, err := e.write(keySmall, e.batch("b1", maxItems, 0))
	mustCode(t, err, codes.Unavailable)
	if e.metric("ingest_produce_errors_total", nil) != 1 {
		t.Error("produce error not counted")
	}

	e.ms.SetDown(false)
	// The failed attempt was refunded, so the full burst is still available now
	// without waiting. The same batch_id is not a duplicate: it was never produced.
	resp, err := e.write(keySmall, e.batch("b1", maxItems, 0))
	if err != nil {
		t.Fatalf("retry after sink recovery: %v", err)
	}
	if resp.Duplicate || resp.AcceptedSamples != maxItems {
		t.Errorf("resp = %v", resp)
	}
	if got := e.ms.BatchIDCounts("small")["b1"]; got != 1 {
		t.Errorf("produced %d times, want 1", got)
	}
}

func TestProduceStatusMapping(t *testing.T) {
	expired, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()

	tests := []struct {
		name string
		ctx  context.Context
		err  error
		want codes.Code
	}{
		{"plain failure", context.Background(), sink.ErrDown, codes.Unavailable},
		{"deadline in the error", context.Background(), context.DeadlineExceeded, codes.DeadlineExceeded},
		{"context expired", expired, fmt.Errorf("kafka: %w", io.ErrUnexpectedEOF), codes.DeadlineExceeded},
		{"cancelled", context.Background(), context.Canceled, codes.Canceled},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := status.Code(produceStatus(tt.ctx, tt.err)); got != tt.want {
				t.Errorf("code = %v, want %v", got, tt.want)
			}
		})
	}
}

type panicSink struct{}

func (panicSink) Produce(context.Context, string, *telemetryv1.WriteRequest) error {
	panic("sink exploded")
}

func TestPanicBecomesInternalAndServerSurvives(t *testing.T) {
	e := newEnv(t, func(o *Options) { o.Sink = panicSink{} })

	_, err := e.write(keyAcme, e.batch("b1", 1, 0))
	mustCode(t, err, codes.Internal)
	// The process is still serving.
	_, err = e.write(keyAcme, e.batch("b2", 1, 0))
	mustCode(t, err, codes.Internal)

	logs := e.logs.String()
	if !strings.Contains(logs, "panic in handler") || !strings.Contains(logs, "sink exploded") || !strings.Contains(logs, "goroutine") {
		t.Errorf("panic and its stack were not logged:\n%s", logs)
	}
	if v := e.metric("ingest_requests_total", map[string]string{"code": "Internal"}); v != 2 {
		t.Errorf("panics counted = %v, want 2", v)
	}
}

func TestHealthIsServingAndNeedsNoKey(t *testing.T) {
	e := newEnv(t)
	hc := grpc_health_v1.NewHealthClient(e.conn)

	resp, err := hc.Check(e.ctx(""), &grpc_health_v1.HealthCheckRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Status != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Errorf("status = %v", resp.Status)
	}
}

func listServices(ctx context.Context, conn *grpc.ClientConn) error {
	stream, err := reflectionpb.NewServerReflectionClient(conn).ServerReflectionInfo(ctx)
	if err != nil {
		return err
	}
	if err := stream.Send(&reflectionpb.ServerReflectionRequest{
		MessageRequest: &reflectionpb.ServerReflectionRequest_ListServices{},
	}); err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	// If the server has already ended the stream, Send reports a bare io.EOF and
	// the real status, such as Unimplemented, only comes out of Recv.
	_, err = stream.Recv()
	return err
}

func TestReflectionOnlyInDevMode(t *testing.T) {
	prod := newEnv(t)
	mustCode(t, listServices(prod.ctx(""), prod.conn), codes.Unimplemented)

	dev := newEnv(t, func(o *Options) { o.Dev = true })
	if err := listServices(dev.ctx(""), dev.conn); err != nil {
		t.Errorf("reflection in dev mode: %v", err)
	}
}

func (e *env) httpDo(method, path string) (int, string) {
	e.t.Helper()
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: 5 * time.Second}
	req, _ := http.NewRequest(method, "http://"+e.httpAddr+path, nil)
	resp, err := client.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(body)
}

func TestHTTPMetricsEndpoint(t *testing.T) {
	e := newEnv(t)
	if _, err := e.write(keyAcme, e.batch("b1", 1, 0)); err != nil {
		t.Fatal(err)
	}
	code, body := e.httpDo(http.MethodGet, "/metrics")
	if code != 200 || !strings.Contains(body, `ingest_requests_total{code="OK",tenant="acme"} 1`) {
		t.Errorf("code %d, body:\n%s", code, body)
	}
}

func TestDebugSinkEndpointOnlyInDevMode(t *testing.T) {
	prod := newEnv(t)
	if code, _ := prod.httpDo(http.MethodPost, "/debug/sink?down=true"); code != http.StatusNotFound {
		t.Errorf("non-dev /debug/sink = %d, want 404", code)
	}

	dev := newEnv(t, func(o *Options) { o.Dev = true })
	if code, _ := dev.httpDo(http.MethodPost, "/debug/sink?down=true"); code != 200 {
		t.Fatalf("dev /debug/sink = %d", code)
	}
	_, err := dev.write(keyAcme, dev.batch("b1", 1, 0))
	mustCode(t, err, codes.Unavailable)

	dev.httpDo(http.MethodPost, "/debug/sink?down=false")
	if _, err := dev.write(keyAcme, dev.batch("b1", 1, 0)); err != nil {
		t.Errorf("after the sink came back: %v", err)
	}
}

// gateSink blocks every Produce until released or the context ends.
type gateSink struct {
	inner   *sink.MemorySink
	entered chan struct{}
	release chan struct{}
}

func newGateSink(inner *sink.MemorySink) *gateSink {
	return &gateSink{inner: inner, entered: make(chan struct{}, 16), release: make(chan struct{})}
}

func (g *gateSink) Produce(ctx context.Context, tenant string, req *telemetryv1.WriteRequest) error {
	g.entered <- struct{}{}
	select {
	case <-g.release:
		return g.inner.Produce(ctx, tenant, req)
	case <-ctx.Done():
		return ctx.Err()
	}
}

func waitFor(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func TestGracefulShutdownFinishesInFlightProduce(t *testing.T) {
	var gate *gateSink
	e := newEnv(t, func(o *Options) {
		gate = newGateSink(o.Sink.(*sink.MemorySink))
		o.Sink = gate
		// Long enough that finishing within it proves GracefulStop returned on
		// its own; the force-stop path has its own test.
		o.ShutdownGrace = time.Minute
	})

	hc := grpc_health_v1.NewHealthClient(e.conn)
	watchCtx, cancelWatch := context.WithCancel(context.Background())
	defer cancelWatch()
	watch, err := hc.Watch(watchCtx, &grpc_health_v1.HealthCheckRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if first, err := watch.Recv(); err != nil || first.Status != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("first status = %v, %v", first, err)
	}

	type result struct {
		resp *telemetryv1.WriteResponse
		err  error
	}
	inflight := make(chan result, 1)
	go func() {
		resp, err := e.write(keyAcme, e.batch("slow", 4, 0))
		inflight <- result{resp, err}
	}()
	waitFor(t, gate.entered, "the write to reach the sink")

	e.cancel() // SIGTERM equivalent
	next, err := watch.Recv()
	if err != nil || next.Status != grpc_health_v1.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("health after shutdown began = %v, %v; want NOT_SERVING", next, err)
	}
	// A real watcher (a load balancer) stops watching once the server says
	// NOT_SERVING. GracefulStop waits for open streams, so close this one.
	cancelWatch()

	close(gate.release) // the sink confirms, after shutdown has started
	r := <-inflight
	if r.err != nil || r.resp.AcceptedSamples != 4 {
		t.Fatalf("in-flight write must complete: resp %v err %v", r.resp, r.err)
	}
	if err := e.stop(); err != nil {
		t.Errorf("Run = %v", err)
	}
	if got := e.ms.Stats("acme").Samples; got != 4 {
		t.Errorf("sink holds %d samples, want 4", got)
	}
}

func TestShutdownForcesStopAfterGracePeriod(t *testing.T) {
	var gate *gateSink
	e := newEnv(t, func(o *Options) {
		gate = newGateSink(o.Sink.(*sink.MemorySink))
		o.Sink = gate
		o.ShutdownGrace = 50 * time.Millisecond
	})

	inflight := make(chan error, 1)
	go func() {
		_, err := e.write(keyAcme, e.batch("stuck", 1, 0))
		inflight <- err
	}()
	waitFor(t, gate.entered, "the write to reach the sink")

	e.cancel()
	if err := e.stop(); err != nil {
		t.Errorf("Run = %v", err)
	}
	if err := <-inflight; err == nil {
		t.Error("a write stuck past the grace period must fail, not be acked")
	}
	if e.ms.Total().Batches != 0 {
		t.Error("an unconfirmed batch must not be in the sink")
	}
}
