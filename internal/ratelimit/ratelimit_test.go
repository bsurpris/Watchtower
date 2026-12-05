package ratelimit

import "testing"

func TestKeysAreLimitedIndependently(t *testing.T) {
	// A negligible refill rate keeps the test independent of timing.
	l, err := New(0.001, 2, 10)
	if err != nil {
		t.Fatal(err)
	}
	if !l.AllowN("a", 2) {
		t.Fatal("first burst for a should be allowed")
	}
	if l.AllowN("a", 1) {
		t.Fatal("a should be exhausted")
	}
	if !l.AllowN("b", 1) {
		t.Fatal("b should have its own bucket")
	}
}
