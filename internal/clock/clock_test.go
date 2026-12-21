package clock

import (
	"testing"
	"time"
)

func TestFakeAfterAndTicker(t *testing.T) {
	f := NewFake(time.Unix(1000, 0))

	after := f.After(5 * time.Second)
	tick := f.NewTicker(2 * time.Second)
	defer tick.Stop()
	if f.Waiters() != 2 {
		t.Fatalf("waiters = %d, want 2", f.Waiters())
	}

	f.Advance(2 * time.Second)
	select {
	case <-tick.C():
	default:
		t.Fatal("ticker should have fired at 2s")
	}
	select {
	case <-after:
		t.Fatal("After fired early")
	default:
	}

	f.Advance(3 * time.Second) // now 5s: After is due, ticker fired again at 4s
	select {
	case <-after:
	default:
		t.Fatal("After should have fired at 5s")
	}
	if got := f.Now(); !got.Equal(time.Unix(1005, 0)) {
		t.Errorf("now = %v", got)
	}
	if f.Waiters() != 1 {
		t.Errorf("waiters = %d, want only the ticker", f.Waiters())
	}

	tick.Stop()
	if f.Waiters() != 0 {
		t.Errorf("waiters = %d after Stop", f.Waiters())
	}
}

func TestFakeAfterNonPositiveFiresImmediately(t *testing.T) {
	f := NewFake(time.Unix(0, 0))
	select {
	case <-f.After(0):
	default:
		t.Fatal("After(0) should be ready")
	}
}
