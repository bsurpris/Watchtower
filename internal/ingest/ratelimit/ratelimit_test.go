package ratelimit

import (
	"context"
	"testing"
	"time"

	"go.uber.org/goleak"

	"watchtower/internal/clock"
	"watchtower/internal/testutil"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m, testutil.LeakOptions()...) }

var start = time.Unix(1_700_000_000, 0)

func TestAllowsUpToBurstThenThrottles(t *testing.T) {
	fake := clock.NewFake(start)
	l := New(fake, time.Minute)

	if _, _, out := l.Reserve("a", 100, 100, 100); out != Allowed {
		t.Fatalf("first full burst: %v", out)
	}
	_, delay, out := l.Reserve("a", 100, 100, 50)
	if out != Throttled {
		t.Fatalf("second request: %v, want Throttled", out)
	}
	// 50 tokens at 100/s refill in 500ms.
	if delay < 450*time.Millisecond || delay > 550*time.Millisecond {
		t.Errorf("delay = %v, want about 500ms", delay)
	}

	// A throttled request must not have consumed tokens: after the advertised
	// delay it fits.
	fake.Advance(delay)
	if _, _, out := l.Reserve("a", 100, 100, 50); out != Allowed {
		t.Errorf("after waiting: %v", out)
	}
}

func TestTenantsAreIsolated(t *testing.T) {
	l := New(clock.NewFake(start), time.Minute)

	if _, _, out := l.Reserve("slow", 10, 10, 10); out != Allowed {
		t.Fatal(out)
	}
	if _, _, out := l.Reserve("slow", 10, 10, 1); out != Throttled {
		t.Fatalf("slow should be throttled, got %v", out)
	}
	if _, _, out := l.Reserve("fast", 1000, 1000, 1000); out != Allowed {
		t.Errorf("fast was affected by slow: %v", out)
	}
}

func TestCostAboveBurstIsTooLarge(t *testing.T) {
	l := New(clock.NewFake(start), time.Minute)
	if _, d, out := l.Reserve("a", 100, 10, 11); out != TooLarge || d != 0 {
		t.Errorf("got %v, delay %v; want TooLarge with no delay", out, d)
	}
}

func TestRefundGivesTokensBack(t *testing.T) {
	l := New(clock.NewFake(start), time.Minute)
	res, _, out := l.Reserve("a", 1, 10, 10)
	if out != Allowed {
		t.Fatal(out)
	}
	if _, _, out := l.Reserve("a", 1, 10, 10); out != Throttled {
		t.Fatalf("bucket should be empty, got %v", out)
	}
	res.Refund()
	if _, _, out := l.Reserve("a", 1, 10, 10); out != Allowed {
		t.Errorf("after refund: %v", out)
	}
}

func TestEvictsIdleTenantsAndResetsTheirBucket(t *testing.T) {
	fake := clock.NewFake(start)
	l := New(fake, 10*time.Minute)

	l.Reserve("idle", 1, 10, 10) // drains its bucket
	l.Reserve("busy", 1, 10, 1)
	fake.Advance(6 * time.Minute)
	l.Reserve("busy", 1, 10, 1) // keeps busy fresh
	fake.Advance(6 * time.Minute)

	if n := l.Evict(); n != 1 {
		t.Fatalf("evicted %d, want 1", n)
	}
	if l.Len() != 1 {
		t.Errorf("len = %d, want 1", l.Len())
	}
	// "idle" starts over with a full bucket.
	if _, _, out := l.Reserve("idle", 1, 10, 10); out != Allowed {
		t.Errorf("evicted tenant should get a fresh bucket, got %v", out)
	}
}

func TestJanitorRunsUntilCancelled(t *testing.T) {
	fake := clock.NewFake(start)
	l := New(fake, time.Minute)
	l.Reserve("a", 1, 1, 1)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { l.Run(ctx, 30*time.Second); close(done) }()

	testutil.Eventually(t, 2*time.Second, func() bool { return fake.Waiters() == 1 }, "janitor should be waiting on its ticker")
	fake.Advance(2 * time.Minute)
	testutil.Eventually(t, 2*time.Second, func() bool { return l.Len() == 0 }, "idle tenant should be evicted")

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("janitor did not stop")
	}
}
