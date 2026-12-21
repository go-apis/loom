package telemetry

import (
	"testing"
	"time"
)

func TestAlgorithmsRate(t *testing.T) {
	start := time.Unix(500, 0)
	end := start.Add(10 * time.Second)
	sample := func(seconds, head int64) HeadSample {
		return HeadSample{start.Add(time.Duration(seconds) * time.Second), head}
	}
	for _, samples := range [][]HeadSample{nil, {sample(1, 5)}, {sample(-1, 1), sample(10, 4)}, {sample(0, 2), sample(0, 3)}, {sample(-22, 1), sample(0, 3)}} {
		if got := Rate(samples, start, end, time.Second); got != nil {
			t.Errorf("want unknown for %v, got %v", samples, *got)
		}
	}
	check := func(want float64, samples ...HeadSample) {
		t.Helper()
		got := Rate(samples, start, end, time.Second)
		if got == nil || *got != want {
			t.Fatalf("%v: got %v, want %v", samples, got, want)
		}
	}
	check(0, sample(-1, 2), sample(0, 2))
	check(1, sample(-21, 2), sample(0, 23))
	check(2, sample(-1, 1), sample(0, 2), sample(5, 12), sample(10, 100))
}
