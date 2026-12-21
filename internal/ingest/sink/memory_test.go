package sink

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.uber.org/goleak"

	"watchtower/internal/clock"
	"watchtower/internal/testutil"
	telemetryv1 "watchtower/proto/telemetry/v1"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m, testutil.LeakOptions()...) }

func req(id string, samples, logs int) *telemetryv1.WriteRequest {
	r := &telemetryv1.WriteRequest{BatchId: id}
	s := &telemetryv1.Series{Labels: map[string]string{"__name__": "x"}}
	for i := 0; i < samples; i++ {
		s.Samples = append(s.Samples, &telemetryv1.Sample{TsMs: int64(i), Value: 1})
	}
	r.Series = []*telemetryv1.Series{s}
	for i := 0; i < logs; i++ {
		r.Logs = append(r.Logs, &telemetryv1.LogLine{Line: "l"})
	}
	return r
}

func TestProduceCountsPerTenant(t *testing.T) {
	m := NewMemory(MemoryOptions{TrackBatchIDs: true})
	if err := m.Produce(context.Background(), "a", req("1", 3, 2)); err != nil {
		t.Fatal(err)
	}
	if err := m.Produce(context.Background(), "b", req("2", 1, 0)); err != nil {
		t.Fatal(err)
	}
	if got := m.Stats("a"); got != (Stats{Batches: 1, Samples: 3, Logs: 2}) {
		t.Errorf("a = %+v", got)
	}
	if got := m.Total(); got != (Stats{Batches: 2, Samples: 4, Logs: 2}) {
		t.Errorf("total = %+v", got)
	}
	if m.BatchIDCounts("a")["1"] != 1 || len(m.Recent()) != 2 {
		t.Error("batch tracking is wrong")
	}
}

func TestFaultInjection(t *testing.T) {
	m := NewMemory(MemoryOptions{})
	m.SetDown(true)
	if err := m.Produce(context.Background(), "a", req("1", 1, 0)); !errors.Is(err, ErrDown) {
		t.Fatalf("err = %v, want ErrDown", err)
	}
	if m.Total().Batches != 0 {
		t.Error("a failed produce must not count")
	}
	m.SetDown(false)

	m.SetErrorRate(0.5)
	m.SetRand(func() float64 { return 0.1 }) // below the rate: fail
	if err := m.Produce(context.Background(), "a", req("2", 1, 0)); !errors.Is(err, ErrInjected) {
		t.Fatalf("err = %v, want ErrInjected", err)
	}
	m.SetRand(func() float64 { return 0.9 }) // above the rate: succeed
	if err := m.Produce(context.Background(), "a", req("3", 1, 0)); err != nil {
		t.Fatal(err)
	}
}

func TestLatencyHonoursContext(t *testing.T) {
	fake := clock.NewFake(time.Unix(0, 0))
	m := NewMemory(MemoryOptions{Clock: fake})
	m.SetLatency(time.Hour)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- m.Produce(ctx, "a", req("1", 1, 0)) }()

	testutil.Eventually(t, 2*time.Second, func() bool { return fake.Waiters() == 1 }, "produce should be waiting")
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("err = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Produce ignored cancellation")
	}
}

func TestRecentIsBounded(t *testing.T) {
	m := NewMemory(MemoryOptions{RecentBatches: 2})
	for _, id := range []string{"1", "2", "3"} {
		_ = m.Produce(context.Background(), "a", req(id, 1, 0))
	}
	got := m.Recent()
	if len(got) != 2 || got[0].BatchId != "2" || got[1].BatchId != "3" {
		t.Errorf("recent = %v", got)
	}
}

func TestDebugHandler(t *testing.T) {
	m := NewMemory(MemoryOptions{})
	h := m.DebugHandler()

	post := func(query string) (int, string) {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/debug/sink?"+query, nil))
		return rec.Code, rec.Body.String()
	}
	code, body := post("down=true&latency=200ms&error_rate=0.1")
	if code != 200 || !strings.Contains(body, "down=true") || !strings.Contains(body, "latency=200ms") {
		t.Errorf("got %d %q", code, body)
	}
	if err := m.Produce(context.Background(), "a", req("1", 1, 0)); err == nil {
		t.Error("sink should be down")
	}
	for _, bad := range []string{"down=maybe", "latency=fast", "error_rate=2"} {
		if code, _ := post(bad); code != http.StatusBadRequest {
			t.Errorf("%s: code = %d", bad, code)
		}
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/debug/sink", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("GET code = %d", rec.Code)
	}
}
