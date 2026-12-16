package clock

import (
	"testing"
	"time"
)

func TestRealClockReturnsCurrentTime(t *testing.T) {
	before := time.Now()
	now := (RealClock{}).Now()
	after := time.Now()

	if now.Before(before) || now.After(after) {
		t.Fatalf("RealClock.Now() = %v, want between %v and %v", now, before, after)
	}
}

func TestFakeClockSetAdvanceAndJump(t *testing.T) {
	start := time.Unix(100, 0).UTC()
	clock := NewFakeClock(start)

	clock.SetTime(time.Unix(200, 0).UTC())
	if got := clock.Now(); !got.Equal(time.Unix(200, 0).UTC()) {
		t.Fatalf("SetTime: got %v", got)
	}

	clock.Advance(10 * time.Second)
	if got := clock.Now(); !got.Equal(time.Unix(210, 0).UTC()) {
		t.Fatalf("Advance: got %v", got)
	}

	clock.Advance(-5 * time.Second)
	if got := clock.Now(); !got.Equal(time.Unix(205, 0).UTC()) {
		t.Fatalf("backward Advance: got %v", got)
	}

	clock.Jump(start)
	if got := clock.Now(); !got.Equal(start) {
		t.Fatalf("Jump: got %v, want %v", got, start)
	}
}
