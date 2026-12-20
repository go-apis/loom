package schema

import (
	"strings"
	"testing"
	"time"
)

func TestParseArchive(t *testing.T) {
	if MaxArchiveDays != 106751 {
		t.Fatalf("MaxArchiveDays = %d, want 106751", MaxArchiveDays)
	}
	if time.Duration(MaxArchiveDays)*24*time.Hour <= 0 {
		t.Fatal("MaxArchiveDays overflows time.Duration")
	}
	good := map[string]int{"90d": 90, "1d": 1, " 7D ": 7, "106751d": 106751}
	for in, want := range good {
		got, err := ParseArchive(in)
		if err != nil || got != want {
			t.Errorf("ParseArchive(%q) = %d, %v; want %d", in, got, err, want)
		}
	}
	for _, in := range []string{
		"", "d", "0d", "-1d", "+1d", "90", "2w", "36h", "1.5d", "90x", "abc",
		"106752d", "99999999999999999999d",
	} {
		if _, err := ParseArchive(in); err == nil || !strings.Contains(err.Error(), "@archive") {
			t.Errorf("ParseArchive(%q): err = %v, want an @archive error", in, err)
		}
	}
}

func TestValidateArchiveDays(t *testing.T) {
	for _, days := range []int{-1, MaxArchiveDays + 1} {
		s := &Schema{Service: "m", Aggregates: []*Aggregate{{Name: "X", ArchiveDays: days, State: &Payload{}}}}
		if err := s.Validate(); err == nil || !strings.Contains(err.Error(), "@archive") {
			t.Errorf("ArchiveDays %d: err = %v, want an @archive error", days, err)
		}
	}
}
