package retry

import (
	"testing"
	"time"
)

func TestStallBackoff(t *testing.T) {
	poll := time.Second
	for attempts, want := range map[int]time.Duration{
		0: 2 * time.Second, 1: 2 * time.Second, 2: 4 * time.Second, 3: 8 * time.Second,
		8: 256 * time.Second, 9: MaxStallBackoff, 1000: MaxStallBackoff,
	} {
		if got := StallBackoff(poll, attempts); got != want {
			t.Errorf("StallBackoff(%v, %d) = %v, want %v", poll, attempts, got, want)
		}
	}
}

func TestAlgorithmsRetryCeiling(t *testing.T) {
	for n, want := range map[int]time.Duration{1: 5, 2: 10, 3: 20, 4: 21, 1000: 21} {
		if got := ceiling(5, 21, n); got != want {
			t.Fatalf("attempt %d: %v, want %v", n, got, want)
		}
		if d := Jitter(5, 21, n); d < 5 || d > want {
			t.Fatalf("attempt %d: %v", n, d)
		}
	}
}
