package statsd

import (
	"bytes"
	"context"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/goleak"

	"watchtower/internal/agent/item"
	"watchtower/internal/agent/metrics"
	"watchtower/internal/clock"
	"watchtower/internal/testutil"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m, testutil.LeakOptions()...) }

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}
func (s *syncBuffer) String() string { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

type rig struct {
	srv  *Server
	reg  *prometheus.Registry
	in   chan item.Item
	fake *clock.Fake
	logs *syncBuffer
	stop func()
	done chan struct{}
}

func newRig(t *testing.T, udp bool) *rig {
	t.Helper()
	reg := prometheus.NewRegistry()
	m := metrics.New(reg)
	in := make(chan item.Item, 1000)
	fake := clock.NewFake(t0)
	logs := &syncBuffer{}
	cfg := Config{
		FlushInterval: 10 * time.Second,
		Labels:        map[string]string{"host": "h1"},
		Emitter:       item.NewEmitter(in, m),
		Metrics:       m,
		Clock:         fake,
		Logger:        slog.New(slog.NewJSONHandler(logs, nil)),
	}
	if udp {
		cfg.UDPAddr = "127.0.0.1:0"
	}
	srv := New(cfg)
	if err := srv.Listen(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { srv.Run(ctx); close(done) }()

	r := &rig{srv: srv, reg: reg, in: in, fake: fake, logs: logs, done: done}
	r.stop = func() {
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("statsd server did not stop")
		}
	}
	t.Cleanup(r.stop)
	testutil.Eventually(t, 5*time.Second, func() bool { return fake.Waiters() == 1 }, "flush ticker running")
	return r
}

func (r *rig) sendUDP(t *testing.T, payload string) {
	t.Helper()
	conn, err := net.Dial("udp", r.srv.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.Write([]byte(payload)); err != nil {
		t.Fatal(err)
	}
}

func (r *rig) drain() []item.Item {
	var out []item.Item
	for {
		select {
		case it := <-r.in:
			out = append(out, it)
		default:
			return out
		}
	}
}

func (r *rig) sum(name string, labels map[string]string) float64 {
	return testutil.Sum(r.reg, name, labels)
}

func TestUDPPacketWithSeveralMetricsAndABadLine(t *testing.T) {
	r := newRig(t, true)
	r.sendUDP(t, "hits:1|c\nhits:2|c|#route:/a\nthis is not statsd\ntemp:21|g\n\nlat:5|ms\n")

	testutil.Eventually(t, 5*time.Second, func() bool { return r.srv.Series() == 4 }, "4 series aggregated from one packet")
	if r.sum("agent_statsd_parse_errors_total", nil) != 1 {
		t.Errorf("parse errors = %v, want 1", r.sum("agent_statsd_parse_errors_total", nil))
	}
	if !strings.Contains(r.logs.String(), "bad statsd line") {
		t.Error("a malformed line should be logged")
	}

	r.fake.Advance(10 * time.Second)
	testutil.Eventually(t, 5*time.Second, func() bool { return len(r.in) >= 7 }, "flush emits 1+1+1+4 points")
	got := r.drain()
	if len(got) != 7 {
		t.Fatalf("%d points, want 7", len(got))
	}
	for _, it := range got {
		if it.Labels["host"] != "h1" || it.TsMs != t0.Add(10*time.Second).UnixMilli() {
			t.Errorf("point %v ts %d: base labels or flush timestamp missing", it.Labels, it.TsMs)
		}
	}
	if r.sum("agent_items_collected_total", map[string]string{"kind": "sample", "source": "statsd"}) != 7 {
		t.Error("flushed points must be counted as collected from statsd")
	}
}

func TestGarbageDoesNotCrashTheListener(t *testing.T) {
	r := newRig(t, true)
	for _, payload := range []string{"\x00\x01\x02\xff\xfe", strings.Repeat("a", 8000), "::::|||", "x:1|c|@|#", "\n\n\n"} {
		r.sendUDP(t, payload)
	}
	r.sendUDP(t, "ok:1|c")
	testutil.Eventually(t, 5*time.Second, func() bool { return r.srv.Series() == 1 }, "the listener should survive and still parse good lines")
	if r.sum("agent_statsd_parse_errors_total", nil) < 3 {
		t.Errorf("parse errors = %v", r.sum("agent_statsd_parse_errors_total", nil))
	}
}

func TestFinalFlushOnShutdownKeepsTheLastInterval(t *testing.T) {
	r := newRig(t, true)
	r.sendUDP(t, "hits:5|c\ntemp:3|g")
	testutil.Eventually(t, 5*time.Second, func() bool { return r.srv.Series() == 2 }, "metrics aggregated")

	r.stop() // no tick has happened: everything is still in the aggregator
	got := r.drain()
	if len(got) != 2 {
		t.Fatalf("%d points after shutdown, want the 2 that were pending", len(got))
	}
	if r.sum("agent_dropped_items_total", nil) != 0 {
		t.Error("nothing should be dropped on a graceful shutdown")
	}
}

func TestHTTPEndpoint(t *testing.T) {
	r := newRig(t, false)
	h := r.srv.Handler()

	post := func(body string) int {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/statsd", strings.NewReader(body)))
		return rec.Code
	}

	if code := post("hits:1|c\nhits:1|c|#a:b\n"); code != http.StatusNoContent {
		t.Errorf("valid body: %d", code)
	}
	if r.srv.Series() != 2 {
		t.Errorf("series = %d", r.srv.Series())
	}
	if code := post("hits:1|c\nnonsense\n"); code != http.StatusNoContent {
		t.Errorf("a mix of good and bad lines: %d, want 204", code)
	}
	if code := post("nonsense\nmore nonsense"); code != http.StatusBadRequest {
		t.Errorf("only bad lines: %d, want 400", code)
	}
	if code := post(""); code != http.StatusNoContent {
		t.Errorf("empty body: %d", code)
	}
	if got := r.sum("agent_statsd_parse_errors_total", nil); got != 3 {
		t.Errorf("parse errors = %v, want 3", got)
	}

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/statsd", nil))
	if rec.Code != http.StatusMethodNotAllowed || rec.Header().Get("Allow") != "POST" {
		t.Errorf("GET: %d, Allow %q", rec.Code, rec.Header().Get("Allow"))
	}

	if code := post(strings.Repeat("a:1|c\n", 200_000)); code != http.StatusRequestEntityTooLarge {
		t.Errorf("1.2 MB body: %d, want 413", code)
	}

	r.fake.Advance(10 * time.Second)
	testutil.Eventually(t, 5*time.Second, func() bool { return len(r.in) >= 2 }, "HTTP-posted metrics flush like UDP ones")
}

func TestHTTPIsRefusedOnceShuttingDown(t *testing.T) {
	r := newRig(t, false)
	h := r.srv.Handler()
	r.stop()

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/statsd", strings.NewReader("hits:1|c")))
	if rec.Code != http.StatusServiceUnavailable {
		t.Errorf("post after shutdown: %d, want 503 so the client knows to retry elsewhere", rec.Code)
	}
}

func TestUDPDisabledWhenNoAddress(t *testing.T) {
	r := newRig(t, false)
	if r.srv.Addr() != nil {
		t.Error("no UDP address was configured")
	}
	r.stop()
}

func TestListenFailsLoudlyOnABadAddress(t *testing.T) {
	srv := New(Config{UDPAddr: "256.0.0.1:99999", Metrics: metrics.New(prometheus.NewRegistry())})
	if err := srv.Listen(); err == nil {
		t.Error("expected an error for an invalid address")
	}
}

// A flush that runs after ctx has ended must still account for every item: the
// aggregator has already handed them over, so an item neither emitted nor
// counted would be lost silently.
func TestFlushAfterCancelCountsEveryItemItCannotEmit(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := metrics.New(reg)
	full := make(chan item.Item) // nobody reads, and it has no room
	srv := New(Config{
		FlushInterval: time.Hour, Labels: map[string]string{"host": "h1"},
		Emitter: item.NewEmitter(full, m), Metrics: m, Clock: clock.NewFake(t0),
	})
	srv.ingest("a:1|c\nb:2|g\nc:3|g\n")
	if srv.Series() != 3 {
		t.Fatalf("series = %d, want 3", srv.Series())
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	srv.flush(ctx)

	got := testutil.Sum(reg, "agent_dropped_items_total", map[string]string{"kind": "sample", "reason": "shutdown"})
	if got != 3 {
		t.Errorf("shutdown drops = %v, want 3: the rest of a flush must not vanish after the first refused item", got)
	}
}
