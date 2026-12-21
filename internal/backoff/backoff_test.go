package backoff

import (
	"testing"
	"time"
)

func TestCeilingDoublesThenCaps(t *testing.T) {
	b := New(100*time.Millisecond, 30*time.Second)
	tests := []struct {
		attempt int
		want    time.Duration
	}{
		{0, 100 * time.Millisecond},
		{1, 200 * time.Millisecond},
		{2, 400 * time.Millisecond},
		{8, 25600 * time.Millisecond},
		{9, 30 * time.Second}, // 51.2s capped
		{10, 30 * time.Second},
		{1000, 30 * time.Second}, // must not overflow
		{1 << 30, 30 * time.Second},
	}
	for _, tt := range tests {
		if got := b.Ceiling(tt.attempt); got != tt.want {
			t.Errorf("Ceiling(%d) = %v, want %v", tt.attempt, got, tt.want)
		}
	}
}

func TestDelayIsUniformBetweenZeroAndTheCeiling(t *testing.T) {
	var r float64
	b := &Backoff{Base: time.Second, Cap: time.Minute, Rand: func() float64 { return r }}

	r = 0
	if got := b.Delay(3); got != 0 {
		t.Errorf("rand 0: %v, want 0", got)
	}
	r = 0.5
	if got := b.Delay(3); got != 4*time.Second { // ceiling 8s
		t.Errorf("rand 0.5: %v, want 4s", got)
	}
	r = 0.999999
	got := b.Delay(3)
	if got >= 8*time.Second || got < 7900*time.Millisecond {
		t.Errorf("rand ~1: %v, want just under 8s", got)
	}
}

func TestDelayNeverExceedsTheCap(t *testing.T) {
	b := New(100*time.Millisecond, 2*time.Second)
	for attempt := 0; attempt < 50; attempt++ {
		for i := 0; i < 200; i++ {
			if d := b.Delay(attempt); d < 0 || d >= 2*time.Second {
				t.Fatalf("attempt %d: delay %v outside [0, 2s)", attempt, d)
			}
		}
	}
}

func TestDefaultRandomSourceActuallyVaries(t *testing.T) {
	b := New(time.Second, time.Minute)
	seen := map[time.Duration]bool{}
	for i := 0; i < 50; i++ {
		seen[b.Delay(5)] = true
	}
	if len(seen) < 10 {
		t.Errorf("only %d distinct delays in 50 draws; jitter looks broken", len(seen))
	}
}

func TestZeroBaseMeansNoDelay(t *testing.T) {
	if d := (&Backoff{Cap: time.Second}).Delay(3); d != 0 {
		t.Errorf("delay = %v, want 0", d)
	}
}
