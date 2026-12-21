package integration

import (
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"watchtower/internal/testutil"
	telemetryv1 "watchtower/proto/telemetry/v1"
)

// findSeries returns the first series called name in anything the sink holds.
func findSeries(rs *recordingSink, name string) *telemetryv1.Series {
	for _, req := range rs.Recent() {
		for _, s := range req.GetSeries() {
			if s.GetLabels()["__name__"] == name {
				return s
			}
		}
	}
	return nil
}

func findLog(rs *recordingSink, text string) (map[string]string, bool) {
	for _, req := range rs.Recent() {
		for _, l := range req.GetLogs() {
			if l.GetLine() == text {
				return l.GetLabels(), true
			}
		}
	}
	return nil, false
}

// The agent's real inputs, through the real pipeline, to ingest: StatsD over UDP
// and over HTTP, and a tailed file, with host and static labels attached.
func TestInputsReachTheSinkWithTheirLabels(t *testing.T) {
	in := newIngest(t, defaultTenants())
	in.Start()
	logPath := filepath.Join(t.TempDir(), "app.log")
	logs := &syncBuffer{}
	ag := startAgent(t, in.addr, keyAcme, newFakeCollector(0, 0), func(s *agentSetup) {
		s.cfg.StatsdUDPAddr = "127.0.0.1:0"
		s.cfg.StatsdFlushInterval = 50 * time.Millisecond
		s.cfg.StaticLabels = map[string]string{"env": "test", "dc": "eu1"}
		s.cfg.LogFiles = []string{logPath}
		s.opts.Logger = newJSONLogger(logs)
	})

	conn, err := net.Dial("udp", ag.a.StatsdAddr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.Write([]byte("web.requests:1|c|#route:home\nweb.depth:12|g\nweb.latency:30|ms\nnot a statsd line\n")); err != nil {
		t.Fatal(err)
	}
	postStatsd(t, ag, "http.requests:5|c\n")

	waitFor(t, 20*time.Second, "the tailer to wait for the file", func() bool {
		return strings.Contains(logs.String(), `"from":"beginning"`)
	})
	if err := os.WriteFile(logPath, []byte("GET /home 200\r\nPOST /cart 500\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	waitFor(t, 20*time.Second, "every input to reach the sink", func() bool {
		_, ok := findLog(in.sink, "POST /cart 500")
		return ok && findSeries(in.sink, "web_requests") != nil && findSeries(in.sink, "web_depth") != nil &&
			findSeries(in.sink, "web_latency_count") != nil && findSeries(in.sink, "http_requests") != nil
	})

	wantBase := map[string]string{"host": "test-host", "env": "test", "dc": "eu1"}
	for name, extra := range map[string]map[string]string{
		"web_requests": {"route": "home"}, "web_depth": nil, "web_latency_count": nil, "web_latency_sum": nil, "http_requests": nil,
	} {
		s := findSeries(in.sink, name)
		if s == nil {
			t.Errorf("series %s missing", name)
			continue
		}
		for k, v := range wantBase {
			if s.GetLabels()[k] != v {
				t.Errorf("%s: label %s = %q, want %q (labels %v)", name, k, s.GetLabels()[k], v, s.GetLabels())
			}
		}
		for k, v := range extra {
			if s.GetLabels()[k] != v {
				t.Errorf("%s: label %s = %q, want %q", name, k, s.GetLabels()[k], v)
			}
		}
	}
	if s := findSeries(in.sink, "web_depth"); s != nil && s.GetSamples()[0].GetValue() != 12 {
		t.Errorf("gauge value = %v, want 12", s.GetSamples()[0].GetValue())
	}
	if s := findSeries(in.sink, "http_requests"); s != nil && s.GetSamples()[0].GetValue() != 5 {
		t.Errorf("counter posted over HTTP = %v, want 5", s.GetSamples()[0].GetValue())
	}

	for _, line := range []string{"GET /home 200", "POST /cart 500"} { // the CR of CRLF is gone
		labels, ok := findLog(in.sink, line)
		if !ok {
			t.Errorf("log line %q did not arrive", line)
			continue
		}
		want := map[string]string{"host": "test-host", "env": "test", "dc": "eu1", "source": logPath}
		for k, v := range want {
			if labels[k] != v {
				t.Errorf("log %q: label %s = %q, want %q", line, k, labels[k], v)
			}
		}
	}

	if testutil.Sum(ag.a.Registry(), "agent_statsd_parse_errors_total", nil) < 1 {
		t.Error("the malformed StatsD line was not counted")
	}
}

func get(t *testing.T, url string) (int, string) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func TestHTTPEndpoints(t *testing.T) {
	in := newIngest(t, defaultTenants())
	in.Start()
	ag := startAgent(t, in.addr, keyAcme, newFakeCollector(5, 0), nil)
	base := "http://" + ag.a.HTTPAddr().String()

	if code, body := get(t, base+"/healthz"); code != 200 || !strings.Contains(body, "ok") {
		t.Errorf("/healthz = %d %q", code, body)
	}
	waitFor(t, 20*time.Second, "metrics to show collected items", func() bool {
		code, body := get(t, base+"/metrics")
		return code == 200 && strings.Contains(body, `agent_items_collected_total{kind="sample",source="fake"}`) &&
			strings.Contains(body, "agent_queue_batches") && strings.Contains(body, "agent_send_duration_seconds_bucket")
	})
	if code, _ := get(t, base+"/v1/statsd"); code != http.StatusMethodNotAllowed {
		t.Errorf("GET /v1/statsd = %d, want 405", code)
	}
	if code, _ := get(t, base+"/nope"); code != http.StatusNotFound {
		t.Errorf("GET /nope = %d, want 404", code)
	}
}

// While the agent is shutting down it reports unhealthy, refuses new StatsD
// posts, and still serves /metrics so the drain can be watched.
func TestHTTPDuringShutdown(t *testing.T) {
	in := newIngest(t, defaultTenants())
	in.Start()
	in.Stop() // unreachable: the shutdown has to wait for its timeout
	ag := startAgent(t, in.addr, keyAcme, newFakeCollector(5, 0), func(s *agentSetup) {
		s.cfg.ShutdownTimeout = 3 * time.Second
	})
	base := "http://" + ag.a.HTTPAddr().String()
	waitFor(t, 20*time.Second, "data to queue", func() bool { return ag.a.QueueLen() >= 1 })

	stopped := make(chan error, 1)
	go func() { stopped <- ag.Stop() }()

	waitFor(t, 20*time.Second, "healthz to turn unhealthy", func() bool {
		code, _ := get(t, base+"/healthz")
		return code == http.StatusServiceUnavailable
	})
	if code, body := get(t, base+"/metrics"); code != 200 || !strings.Contains(body, "agent_queue_batches") {
		t.Errorf("/metrics during shutdown = %d", code)
	}
	waitFor(t, 20*time.Second, "StatsD posts to be refused", func() bool {
		resp, err := http.Post(base+"/v1/statsd", "text/plain", strings.NewReader("late.metric:1|c\n"))
		if err != nil {
			return false
		}
		resp.Body.Close()
		return resp.StatusCode == http.StatusServiceUnavailable
	})
	if err := <-stopped; err != nil {
		t.Fatal(err)
	}
}
