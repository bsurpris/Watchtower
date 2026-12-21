package integration

import (
	"context"
	"testing"
	"time"

	"watchtower/internal/loadgen"
	"watchtower/internal/testutil"
)

// load runs one load generator for d and returns what it achieved.
func load(t *testing.T, cfg loadgen.DirectConfig, d time.Duration) (loadgen.Snapshot, time.Duration) {
	t.Helper()
	stats := &loadgen.Stats{}
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	began := time.Now()
	if err := loadgen.RunDirect(ctx, cfg, stats); err != nil {
		t.Fatal(err)
	}
	return stats.Snapshot(), time.Since(began)
}

// 5. One tenant hitting its limit is throttled, and another tenant on the same
// ingest does not notice.
//
// "Flat out" for the fast tenant means 50,000 samples/s, half its 100,000/s
// limit: a tenant that sends more than its limit is throttled by definition, so
// the isolation question is only meaningful below it. The slow tenant sends with
// no pacing at all, about 1,000 times its limit.
func TestThrottlingIsolation(t *testing.T) {
	const (
		slowLimit = 1000
		fastLimit = 100_000
		fastRate  = 50_000
		maxItems  = 100 // per request; also the smallest legal burst
	)
	in := newIngest(t,
		tenantsYAML([4]any{keySlow, "slow", slowLimit, maxItems}, [4]any{keyFast, "fast", fastLimit, fastLimit}),
		withMaxItems(maxItems))
	in.Start()

	fast := loadgen.DirectConfig{Addr: in.addr, APIKey: keyFast, Rate: fastRate, BatchSize: maxItems, Workers: 2, Metric: "fast_metric"}
	slow := loadgen.DirectConfig{Addr: in.addr, APIKey: keySlow, BatchSize: maxItems, Workers: 4, Metric: "slow_metric"}

	// Phase 1: the fast tenant alone.
	alone, aloneFor := load(t, fast, 2*time.Second)
	aloneRate := float64(alone.Accepted) / aloneFor.Seconds()
	t.Logf("fast tenant alone: %.0f samples/s (%+v)", aloneRate, alone)
	if alone.Throttled != 0 || alone.Failed != 0 {
		t.Fatalf("the fast tenant was refused even when alone: %+v", alone)
	}

	// Phase 2: both at once for 5 seconds.
	type result struct {
		s    loadgen.Snapshot
		took time.Duration
	}
	slowDone, fastDone := make(chan result, 1), make(chan result, 1)
	go func() { s, d := load(t, slow, 5*time.Second); slowDone <- result{s, d} }()
	go func() { s, d := load(t, fast, 5*time.Second); fastDone <- result{s, d} }()
	slowRes, fastRes := <-slowDone, <-fastDone

	slowRate := float64(slowRes.s.Accepted) / slowRes.took.Seconds()
	fastRate2 := float64(fastRes.s.Accepted) / fastRes.took.Seconds()
	t.Logf("slow tenant: %.0f samples/s (%+v)", slowRate, slowRes.s)
	t.Logf("fast tenant with the slow one running: %.0f samples/s (%+v)", fastRate2, fastRes.s)

	// The slow tenant is throttled, told when to come back, and ends up at its limit.
	if slowRes.s.Throttled == 0 {
		t.Error("the slow tenant was never throttled")
	}
	if slowRes.s.Failed != 0 {
		t.Errorf("the slow tenant saw failures other than throttling: %+v", slowRes.s)
	}
	if slowRate < slowLimit*0.8 || slowRate > slowLimit*1.2 {
		t.Errorf("slow tenant accepted %.0f samples/s, want within 20%% of its limit %d", slowRate, slowLimit)
	}

	// The fast tenant never sees a throttle, and keeps its throughput.
	if fastRes.s.Throttled != 0 || fastRes.s.Failed != 0 {
		t.Errorf("the fast tenant was throttled or failed: %+v", fastRes.s)
	}
	if fastRate2 < aloneRate*0.8 {
		t.Errorf("fast tenant got %.0f samples/s with the slow one running against %.0f alone", fastRate2, aloneRate)
	}

	// The server's own view agrees.
	reg := in.Registry()
	if got := testutil.Sum(reg, "ingest_throttled_requests_total", map[string]string{"tenant": "fast"}); got != 0 {
		t.Errorf("ingest throttled the fast tenant %v times", got)
	}
	if got := testutil.Sum(reg, "ingest_throttled_requests_total", map[string]string{"tenant": "slow"}); got == 0 {
		t.Error("ingest never throttled the slow tenant")
	}
}
