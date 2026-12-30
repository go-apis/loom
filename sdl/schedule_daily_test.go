package sdl

import (
	"strings"
	"testing"
	"time"
)

// A schedule may name the UTC time of day it runs at.
func TestProductGapG59(t *testing.T) {
	const agg = `service s
aggregate Watch {
  state { n: int }
  command Tick -> Ticked
  event Ticked { n: int! }
}
`
	for src, want := range map[string]time.Duration{
		"every 1d at 00:00":     0,
		"every 24h at 06:30":    6*time.Hour + 30*time.Minute,
		"every 1d at 23:59:30 ": 24*time.Hour - 30*time.Second,
	} {
		s, err := Parse(agg + "schedule x " + src + " -> Tick @in(p)")
		if err == nil {
			err = s.Validate()
		}
		if err != nil {
			t.Fatalf("%q: %v", src, err)
		}
		if at, daily, err := s.Schedules[0].TimeOfDay(); at != want || !daily || err != nil {
			t.Errorf("%q: at %s, %v, %v; want %s", src, at, daily, err, want)
		}
	}
	for src, want := range map[string]string{
		"every 1h at 00:00":   "wants every 1d",
		"every 2d at 00:00":   "wants every 1d",
		"every 1d at 24:00":   "is not a UTC time of day",
		"every 1d at 6:30":    "is not a UTC time of day",
		"every 1d at 06":      "is not a UTC time of day",
		"every 1d at 06:30Z":  "is not a UTC time of day",
		"every 1d at noon":    "wants a UTC time of day",
		"every 1d at 06:":     "wants a UTC time of day",
		`every 1d at "06:30"`: "wants a UTC time of day",
	} {
		s, err := Parse(agg + "schedule x " + src + " -> Tick @in(p)")
		if err == nil {
			err = s.Validate()
		}
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%q: err = %v, want one saying %q", src, err, want)
		}
	}
	s, err := Parse(agg + "schedule x every 1d -> Tick @in(p)")
	if err != nil {
		t.Fatal(err)
	}
	if _, daily, err := s.Schedules[0].TimeOfDay(); daily || err != nil {
		t.Errorf("a plain interval is daily = %v, %v", daily, err)
	}
}
