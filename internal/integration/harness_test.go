package integration

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"watchtower/internal/agent"
	"watchtower/internal/agent/collect"
	"watchtower/internal/agent/item"
	"watchtower/internal/ingest/auth"
	"watchtower/internal/ingest/server"
	"watchtower/internal/ingest/sink"
	"watchtower/internal/ingest/validate"
	"watchtower/internal/testutil"
	telemetryv1 "watchtower/proto/telemetry/v1"
)

func TestMain(m *testing.M) {
	if os.Getenv(storagedAddrEnv) != "" { // started by a test, to be storaged
		runStoraged()
		return
	}
	goleak.VerifyTestMain(m, testutil.LeakOptions()...)
}

// ---------------------------------------------------------------- the sink

// recordingSink wraps MemorySink and remembers each batch it accepted, so tests
// can count distinct delivered items even when a batch arrived twice (an ack
// lost to a killed server is retried, and a restarted ingest has forgotten it).
type recordingSink struct {
	*sink.MemorySink

	mu       sync.Mutex
	batches  map[string]counts // tenant + "/" + batch_id
	accepted int               // successful Produce calls
	newest   map[string]int64  // newest timestamp received, by tenant and series
	late     int               // samples that arrived after a newer one of their series
}

type counts struct{ samples, logs int64 }

func newRecordingSink() *recordingSink {
	return &recordingSink{MemorySink: sink.NewMemory(sink.MemoryOptions{TrackBatchIDs: true}), batches: map[string]counts{}, newest: map[string]int64{}}
}

func (r *recordingSink) Produce(ctx context.Context, tenant string, req *telemetryv1.WriteRequest) error {
	if err := r.MemorySink.Produce(ctx, tenant, req); err != nil {
		return err
	}
	var c counts
	for _, s := range req.GetSeries() {
		c.samples += int64(len(s.GetSamples()))
	}
	c.logs = int64(len(req.GetLogs()))
	r.mu.Lock()
	if _, again := r.batches[tenant+"/"+req.GetBatchId()]; !again { // a redelivery is not reordering
		r.checkOrder(tenant, req)
	}
	r.batches[tenant+"/"+req.GetBatchId()] = c
	r.accepted++
	r.mu.Unlock()
	return nil
}

// checkOrder counts the samples a store that keeps each series in time order
// (dropping what is older than what it has) would throw away. r.mu is held.
func (r *recordingSink) checkOrder(tenant string, req *telemetryv1.WriteRequest) {
	for _, s := range req.GetSeries() {
		key := tenant + fmt.Sprint(s.GetLabels()) // fmt prints a map with sorted keys
		for _, smp := range s.GetSamples() {
			if smp.GetTsMs() < r.newest[key] {
				r.late++
				continue
			}
			r.newest[key] = smp.GetTsMs()
		}
	}
}

func (r *recordingSink) lateSamples() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.late
}

// distinct is what the sink holds for tenant, counting each batch_id once.
func (r *recordingSink) distinct(tenant string) (samples, logs int64, batches int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for k, c := range r.batches {
		if len(k) > len(tenant) && k[:len(tenant)+1] == tenant+"/" {
			samples += c.samples
			logs += c.logs
			batches++
		}
	}
	return
}

// ---------------------------------------------------------------- the server

const (
	keyAcme = "acme-test-key"
	keySlow = "slow-test-key"
	keyFast = "fast-test-key"
)

func tenantsYAML(entries ...[4]any) []byte {
	var b bytes.Buffer
	b.WriteString("tenants:\n")
	for _, e := range entries {
		fmt.Fprintf(&b, "  %s:\n    id: %v\n    samples_per_sec: %v\n    burst: %v\n", auth.HashKey(e[0].(string)), e[1], e[2], e[3])
	}
	return b.Bytes()
}

// defaultTenants has one tenant with a limit no test comes near.
func defaultTenants() []byte { return tenantsYAML([4]any{keyAcme, "acme", 1_000_000, 1_000_000}) }

type ingestNode struct {
	t      *testing.T
	store  *auth.Store
	sink   *recordingSink
	limits validate.Limits
	wrap   func(net.Listener) net.Listener

	addr string // fixed after the first Start, so a restart can reuse it

	mu      sync.Mutex
	current *runningIngest
}

type runningIngest struct {
	srv    *server.Server
	cancel context.CancelFunc
	done   chan error
}

type ingestOption func(*ingestNode)

func withMaxItems(n int) ingestOption { return func(i *ingestNode) { i.limits.MaxItemsPerRequest = n } }
func withListenerWrap(f func(net.Listener) net.Listener) ingestOption {
	return func(i *ingestNode) { i.wrap = f }
}

func newIngest(t *testing.T, tenants []byte, opts ...ingestOption) *ingestNode {
	t.Helper()
	n := &ingestNode{t: t, sink: newRecordingSink(), limits: validate.DefaultLimits()}
	for _, o := range opts {
		o(n)
	}
	store, err := auth.Parse(tenants, n.limits.MaxItemsPerRequest)
	if err != nil {
		t.Fatal(err)
	}
	n.store = store
	t.Cleanup(n.Stop)
	return n
}

// Start runs the server. The first call picks a free loopback port; later calls
// use the same one.
func (n *ingestNode) Start() {
	n.t.Helper()
	addr := n.addr
	if addr == "" {
		addr = "127.0.0.1:0"
	}
	var grpcLis net.Listener
	// A just-stopped server may hold the port for a moment.
	testutil.Eventually(n.t, 10*time.Second, func() bool {
		l, err := net.Listen("tcp", addr)
		if err != nil {
			return false
		}
		grpcLis = l
		return true
	}, "bind "+addr)
	n.addr = grpcLis.Addr().String()
	if n.wrap != nil {
		grpcLis = n.wrap(grpcLis)
	}
	httpLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		n.t.Fatal(err)
	}

	srv := server.New(server.Options{
		Auth: n.store, Sink: n.sink, Limits: n.limits,
		// A short grace so Stop behaves like a kill: in-flight calls are cut off.
		ShutdownGrace: 50 * time.Millisecond,
		Logger:        slog.New(slog.DiscardHandler),
		Registry:      prometheus.NewRegistry(),
	})
	ctx, cancel := context.WithCancel(context.Background())
	run := &runningIngest{srv: srv, cancel: cancel, done: make(chan error, 1)}
	go func() { run.done <- srv.Run(ctx, grpcLis, httpLis) }()
	n.mu.Lock()
	n.current = run
	n.mu.Unlock()
}

// Stop shuts the server down and waits for it. In-flight calls are cut off after
// a short grace, so the clients see a dead server. It is safe to call twice.
func (n *ingestNode) Stop() {
	n.mu.Lock()
	run := n.current
	n.current = nil
	n.mu.Unlock()
	if run == nil {
		return
	}
	run.cancel()
	select {
	case err := <-run.done:
		if err != nil {
			n.t.Errorf("ingest stopped with an error: %v", err)
		}
	case <-time.After(20 * time.Second):
		n.t.Error("ingest did not stop")
	}
}

// Registry is the current server's metrics registry.
func (n *ingestNode) Registry() *prometheus.Registry {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.current == nil {
		return prometheus.NewRegistry()
	}
	return n.current.srv.Registry()
}

// countingListener counts the bytes the server reads from its clients, which is
// what actually crossed the wire (compressed, if compression is on).
type countingListener struct {
	net.Listener
	bytes *atomic.Int64
}

func (l countingListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return countingConn{Conn: c, n: l.bytes}, nil
}

type countingConn struct {
	net.Conn
	n *atomic.Int64
}

func (c countingConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	c.n.Add(int64(n))
	return n, err
}

// ---------------------------------------------------------------- the collector

// fakeCollector stands in for the host collector. Each collection returns a
// fixed number of samples and log lines, and the collector counts what it
// returned: that is "produced" in the delivery invariant.
type fakeCollector struct {
	perTick, logsPerTick int

	mu      sync.Mutex
	enabled bool
	seq     int
	samples int64
	logs    int64
}

func newFakeCollector(perTick, logsPerTick int) *fakeCollector {
	return &fakeCollector{perTick: perTick, logsPerTick: logsPerTick, enabled: true}
}

func (c *fakeCollector) Name() string { return "fake" }

func (c *fakeCollector) Collect(context.Context) ([]item.Item, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.enabled {
		return nil, nil
	}
	now := time.Now().UnixMilli()
	items := make([]item.Item, 0, c.perTick+c.logsPerTick)
	for i := 0; i < c.perTick; i++ {
		c.seq++
		// Realistic: a few metric names and label values repeated all the time, so
		// the data compresses the way real telemetry does.
		items = append(items, item.Sample(map[string]string{
			"__name__": fmt.Sprintf("fake_metric_%d", c.seq%5),
			"host":     "test-host",
			"service":  "checkout",
			"region":   "eu-west-1",
		}, now, float64(c.seq)))
	}
	for i := 0; i < c.logsPerTick; i++ {
		c.seq++
		items = append(items, item.Log(map[string]string{"host": "test-host", "source": "fake"}, now,
			fmt.Sprintf("request %d handled in 12ms status=200 route=/api/v1/orders", c.seq)))
	}
	c.samples += int64(c.perTick)
	c.logs += int64(c.logsPerTick)
	return items, nil
}

// addExternal counts items that other inputs (StatsD, the log tailer) produced,
// so the invariant covers every input of the agent.
func (c *fakeCollector) addExternal(samples, logs int64) {
	c.mu.Lock()
	c.samples += samples
	c.logs += logs
	c.mu.Unlock()
}

func (c *fakeCollector) pause() {
	c.mu.Lock()
	c.enabled = false
	c.mu.Unlock()
}

func (c *fakeCollector) produced() (samples, logs int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.samples, c.logs
}

var _ collect.Collector = (*fakeCollector)(nil)

// ---------------------------------------------------------------- the agent

// attempt is one Write call as the agent's client saw it.
type attempt struct {
	start, end time.Time
	code       codes.Code
}

type attemptLog struct {
	mu sync.Mutex
	a  []attempt
}

func (l *attemptLog) interceptor() grpc.DialOption {
	return grpc.WithChainUnaryInterceptor(func(ctx context.Context, method string, req, reply any,
		cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		start := time.Now()
		err := invoker(ctx, method, req, reply, cc, opts...)
		l.mu.Lock()
		l.a = append(l.a, attempt{start: start, end: time.Now(), code: status.Code(err)})
		l.mu.Unlock()
		return err
	})
}

func (l *attemptLog) snapshot() []attempt {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]attempt(nil), l.a...)
}

// runningAgent is an agent running in this process.
type runningAgent struct {
	t        *testing.T
	a        *agent.Agent
	cfg      agent.Config
	col      *fakeCollector
	attempts *attemptLog
	cancel   context.CancelFunc
	done     chan error
	stopped  bool
}

type agentSetup struct {
	cfg  agent.Config
	opts agent.Options
	col  *fakeCollector
}

// startAgent starts an agent against ingest at addr. mutate adjusts the config
// before it starts. The fake collector runs every 10 ms.
func startAgent(t *testing.T, addr, key string, col *fakeCollector, mutate func(*agentSetup)) *runningAgent {
	t.Helper()
	cfg := agent.Defaults()
	cfg.IngestAddr = addr
	cfg.APIKey = key
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.StatsdUDPAddr = ""
	cfg.HostInterval = 10 * time.Millisecond
	cfg.BatchFlushInterval = 20 * time.Millisecond
	cfg.BackoffBase = 20 * time.Millisecond
	cfg.BackoffCap = 320 * time.Millisecond
	cfg.SendTimeout = 2 * time.Second
	cfg.ShutdownTimeout = 5 * time.Second
	cfg.Compression = "none"

	attempts := &attemptLog{}
	setup := &agentSetup{cfg: cfg, col: col, opts: agent.Options{
		Collectors:  []collect.Collector{col},
		DialOptions: []grpc.DialOption{attempts.interceptor()},
		Hostname:    "test-host",
		Logger:      slog.New(slog.DiscardHandler),
	}}
	if mutate != nil {
		mutate(setup)
	}

	a, err := agent.New(setup.cfg, setup.opts)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	r := &runningAgent{t: t, a: a, cfg: setup.cfg, col: col, attempts: attempts, cancel: cancel, done: make(chan error, 1)}
	go func() { r.done <- a.Run(ctx) }()
	t.Cleanup(func() { r.Stop() })
	return r
}

// Stop cancels the agent's root context and waits for Run to return.
func (r *runningAgent) Stop() error {
	if r.stopped {
		return nil
	}
	r.stopped = true
	r.cancel()
	select {
	case err := <-r.done:
		return err
	case <-time.After(30 * time.Second):
		r.t.Error("agent did not stop")
		return nil
	}
}

// ---------------------------------------------------------------- the invariant

// totals are the agent's own counters.
type totals struct {
	collected, sent, dropped, rejected map[string]float64 // by kind
}

func readTotals(reg prometheus.Gatherer) totals {
	t := totals{collected: map[string]float64{}, sent: map[string]float64{}, dropped: map[string]float64{}, rejected: map[string]float64{}}
	for _, kind := range []string{"sample", "log"} {
		l := map[string]string{"kind": kind}
		t.collected[kind] = testutil.Sum(reg, "agent_items_collected_total", l)
		t.sent[kind] = testutil.Sum(reg, "agent_sent_items_total", l)
		t.dropped[kind] = testutil.Sum(reg, "agent_dropped_items_total", l)
		t.rejected[kind] = testutil.Sum(reg, "agent_rejected_items_total", l)
	}
	return t
}

func droppedFor(reg prometheus.Gatherer, kind, reason string) float64 {
	return testutil.Sum(reg, "agent_dropped_items_total", map[string]string{"kind": kind, "reason": reason})
}

// settled reports whether every item the collector produced has an outcome: it
// was acknowledged by ingest, or counted as dropped, and nothing waits in the
// queue.
func (r *runningAgent) settled() (bool, string) {
	ps, pl := r.col.produced()
	tt := readTotals(r.a.Registry())
	// sent counts every item in an acknowledged batch, including any ingest rejected.
	okS := tt.sent["sample"]+tt.dropped["sample"] == float64(ps)
	okL := tt.sent["log"]+tt.dropped["log"] == float64(pl)
	desc := fmt.Sprintf("produced %d/%d, sent %v/%v, dropped %v/%v, rejected %v/%v, queue %d",
		ps, pl, tt.sent["sample"], tt.sent["log"], tt.dropped["sample"], tt.dropped["log"],
		tt.rejected["sample"], tt.rejected["log"], r.a.QueueLen())
	return okS && okL && r.a.QueueLen() == 0, desc
}

// settle stops the collector and waits for every produced item to have an outcome.
func (r *runningAgent) settle(timeout time.Duration) {
	r.t.Helper()
	r.col.pause()
	var desc string
	testutil.Eventually(r.t, timeout, func() bool {
		var ok bool
		ok, desc = r.settled()
		return ok
	}, "every produced item should be delivered or counted as dropped")
	r.t.Logf("settled: %s", desc)
}

// assertDeliveryInvariant checks "delivered + dropped == produced", exactly, for
// samples and for logs, and that what the agent was told was delivered is what
// the sink holds:
//
//   - produced (counted by the collector) == acknowledged + dropped, from the
//     agent's metrics: nothing is lost silently on the agent side. Acknowledged
//     includes any items ingest rejected as invalid, which it reports separately;
//   - the sink's distinct delivered items == acknowledged - rejected: ingest never
//     said OK for a batch the sink does not hold, and holds nothing it did not
//     say OK to.
//
// Together: delivered (to the sink) + rejected + dropped == produced. It must be
// called after settle, or after the agent has stopped.
func assertDeliveryInvariant(t *testing.T, r *runningAgent, tenant string, rs *recordingSink) totals {
	t.Helper()
	ps, pl := r.col.produced()
	tt := readTotals(r.a.Registry())
	ds, dl, _ := rs.distinct(tenant)

	check := func(kind string, produced, delivered int64) {
		sent, dropped, rejected := tt.sent[kind], tt.dropped[kind], tt.rejected[kind]
		if float64(produced) != sent+dropped {
			t.Errorf("%s: produced %d != acknowledged %v + dropped %v: items were lost silently or counted twice",
				kind, produced, sent, dropped)
		}
		if float64(delivered) != sent-rejected {
			t.Errorf("%s: the sink holds %d, but ingest acknowledged %v and rejected %v", kind, delivered, sent, rejected)
		}
		if float64(produced) != float64(delivered)+dropped+rejected {
			t.Errorf("%s: delivered %d + dropped %v + rejected %v != produced %d", kind, delivered, dropped, rejected, produced)
		}
	}
	check("sample", ps, ds)
	check("log", pl, dl)
	return tt
}

// syncBuffer is a bytes.Buffer that is safe to write from the agent's goroutines
// while a test reads it.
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

func newJSONLogger(w *syncBuffer) *slog.Logger { return slog.New(slog.NewJSONHandler(w, nil)) }

func containsAll(s string, parts ...string) bool {
	for _, p := range parts {
		if !strings.Contains(s, p) {
			return false
		}
	}
	return true
}

// postStatsd sends StatsD lines to the agent's HTTP endpoint and requires 204.
func postStatsd(t *testing.T, r *runningAgent, body string) {
	t.Helper()
	resp, err := http.Post("http://"+r.a.HTTPAddr().String()+"/v1/statsd", "text/plain", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("POST /v1/statsd = %d, want 204", resp.StatusCode)
	}
}

// waitFor is testutil.Eventually with the rest of the arguments in a friendlier order.
func waitFor(t *testing.T, timeout time.Duration, msg string, cond func() bool) {
	t.Helper()
	testutil.Eventually(t, timeout, cond, msg)
}
