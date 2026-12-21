package dedup

import (
	"fmt"
	"testing"
	"time"

	"watchtower/internal/clock"
)

var start = time.Unix(1_700_000_000, 0)

func TestHitAndMiss(t *testing.T) {
	d := New(clock.NewFake(start), time.Minute, 10)
	if d.Seen("a", "1") {
		t.Fatal("nothing recorded yet")
	}
	d.Record("a", "1")
	if !d.Seen("a", "1") {
		t.Error("recorded ID should be seen")
	}
	if d.Seen("b", "1") {
		t.Error("the same ID for another tenant is a different batch")
	}
	if d.Seen("a", "2") {
		t.Error("another ID should miss")
	}
}

func TestExpiresAfterTTL(t *testing.T) {
	fake := clock.NewFake(start)
	d := New(fake, 10*time.Minute, 10)
	d.Record("a", "1")

	fake.Advance(9 * time.Minute)
	if !d.Seen("a", "1") {
		t.Error("should still be remembered after 9 minutes")
	}
	fake.Advance(2 * time.Minute)
	if d.Seen("a", "1") {
		t.Error("should have expired after 11 minutes")
	}
	if d.Len() != 0 {
		t.Errorf("len = %d, expired entry should be gone", d.Len())
	}
}

func TestCapEvictsOldest(t *testing.T) {
	fake := clock.NewFake(start)
	d := New(fake, time.Hour, 3)
	for i := 1; i <= 5; i++ {
		d.Record("a", fmt.Sprint(i))
		fake.Advance(time.Second)
	}
	if d.Len() != 3 {
		t.Fatalf("len = %d, want 3", d.Len())
	}
	for _, id := range []string{"1", "2"} {
		if d.Seen("a", id) {
			t.Errorf("%s should have been evicted", id)
		}
	}
	for _, id := range []string{"3", "4", "5"} {
		if !d.Seen("a", id) {
			t.Errorf("%s should remain", id)
		}
	}
}

func TestRecordingAgainRefreshesTheEntry(t *testing.T) {
	fake := clock.NewFake(start)
	d := New(fake, 10*time.Minute, 10)
	d.Record("a", "1")
	fake.Advance(8 * time.Minute)
	d.Record("a", "1")
	fake.Advance(8 * time.Minute)
	if !d.Seen("a", "1") {
		t.Error("a re-recorded ID should live a full TTL from the second record")
	}
	if d.Len() != 1 {
		t.Errorf("len = %d, want 1", d.Len())
	}
}
