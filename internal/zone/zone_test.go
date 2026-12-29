package zone

import (
	"slices"
	"testing"
	"time"
)

func TestYear(t *testing.T) {
	for _, tc := range []struct {
		zone, at string
		year     int
	}{
		{"America/New_York", "2026-01-01T04:59:59.999999Z", 2025},
		{"America/New_York", "2026-01-01T05:00:00Z", 2026},
		{"Europe/Berlin", "2025-12-31T22:59:59Z", 2025},
		{"Europe/Berlin", "2025-12-31T23:00:00Z", 2026},
		{"Asia/Kolkata", "2025-12-31T18:29:59Z", 2025},
		{"Asia/Kolkata", "2025-12-31T18:30:00Z", 2026},
		{"Etc/GMT+12", "2026-01-01T11:59:59Z", 2025},
		{"Etc/GMT+12", "2026-01-01T12:00:00Z", 2026},
		{"UTC", "2025-12-31T23:59:59Z", 2025},
		{"UTC", "2026-01-01T00:00:00Z", 2026},
		// Lima went from midnight to one o'clock
		{"America/Lima", "1994-01-01T04:30:00Z", 1993},
		{"America/Lima", "1994-01-01T04:59:59Z", 1993},
		{"America/Lima", "1994-01-01T05:00:00Z", 1994},
		// Kiritimati had no 31 December
		{"Pacific/Kiritimati", "1994-12-31T09:59:59Z", 1994},
		{"Pacific/Kiritimati", "1994-12-31T10:00:00Z", 1995},
		// Phoenix went back an hour at one minute past midnight
		{"America/Phoenix", "1944-01-01T05:59:59Z", 1943},
		{"America/Phoenix", "1944-01-01T06:00:30Z", 1944},
		{"America/Phoenix", "1944-01-01T06:01:00Z", 1943},
		{"America/Phoenix", "1944-01-01T06:30:00Z", 1943},
		{"America/Phoenix", "1944-01-01T07:00:00Z", 1944},
	} {
		z, err := Load(tc.zone)
		if err != nil {
			t.Fatal(err)
		}
		at, err := time.Parse(time.RFC3339, tc.at)
		if err != nil {
			t.Fatal(err)
		}
		if got := z.Year(at); got != tc.year {
			t.Errorf("%s: %s is in %d, want %d", tc.zone, tc.at, got, tc.year)
		}
	}
}

func TestEarliestYear(t *testing.T) {
	for _, tc := range []struct {
		zone, at string
		year     int
	}{
		{"America/New_York", "2026-01-01T04:59:59Z", 2025},
		{"America/New_York", "2026-01-01T05:00:00Z", 2026},
		{"America/New_York", "2026-05-01T00:00:00Z", 2026},
		{"UTC", "2026-01-01T00:00:00Z", 2026}, // which has no change
		// on the last day of a leap year, by UTC, ZoneBounds gives an end that is past
		{"Africa/Cairo", "2024-12-31T00:00:00Z", 2024},
		{"Africa/Cairo", "2024-12-31T21:59:59Z", 2024},
		{"Africa/Cairo", "2024-12-31T22:00:00Z", 2025},
		{"Africa/Cairo", "2025-01-01T00:00:00Z", 2025},
		// see TestYear
		{"America/Phoenix", "1944-01-01T05:59:59Z", 1943},
		{"America/Phoenix", "1944-01-01T06:00:00Z", 1943},
		{"America/Phoenix", "1944-01-01T06:00:59.999999Z", 1943},
		{"America/Phoenix", "1944-01-01T06:01:00Z", 1943},
		{"America/Phoenix", "1944-01-01T07:00:00Z", 1944},
	} {
		z, err := Load(tc.zone)
		if err != nil {
			t.Fatal(err)
		}
		at, err := time.Parse(time.RFC3339, tc.at)
		if err != nil {
			t.Fatal(err)
		}
		if got := z.EarliestYear(at); got != tc.year {
			t.Errorf("%s: from %s on the earliest is %d, want %d", tc.zone, tc.at, got, tc.year)
		}
	}
}

// TestEarliestYearEveryZone: in each zone, no later moment has an earlier year than the method
// says, and one has that year. Between two changes the year only goes up, so the search looks
// at the moment and at all changes after it.
func TestEarliestYearEveryZone(t *testing.T) {
	// as in TestEveryZone
	first, last := time.Date(1800, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2041, 7, 1, 0, 0, 0, 0, time.UTC)
	back := map[string]bool{}
	for name := range files() {
		z, err := Load(name)
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		var changes []time.Time
		for at := first.In(z.loc); ; {
			_, end := at.ZoneBounds()
			if end.IsZero() || end.After(last) {
				break
			}
			if !end.After(at) { // the last day of a leap year, see EarliestYear
				at = at.Add(time.Hour)
				continue
			}
			changes, at = append(changes, end), end
		}
		moments := []time.Time{first}
		for _, at := range changes {
			moments = append(moments, at.Add(-time.Second), at.Add(-time.Nanosecond), at, at.Add(time.Second))
		}
		for year := 1800; year <= 2041; year++ {
			midnight := time.Date(year, 1, 1, 0, 0, 0, 0, z.loc)
			moments = append(moments, midnight.Add(-time.Second), midnight, midnight.Add(time.Second))
		}
		slices.SortFunc(moments, time.Time.Compare)

		next, least := len(changes), z.Year(last) // the least year of the changes after the moment
		for _, at := range slices.Backward(moments) {
			for ; next > 0 && changes[next-1].After(at); next-- {
				least = min(least, z.Year(changes[next-1]))
			}
			want := min(z.Year(at), least)
			if got := z.EarliestYear(at); got != want {
				t.Errorf("%s: from %s on the earliest is %d, want %d", name, at, got, want)
			}
			if want < z.Year(at) {
				back[name] = true
			}
		}
	}
	if !back["America/Phoenix"] || back["America/New_York"] {
		t.Errorf("the zones that went back to the old year are %v", back)
	}
	t.Logf("%d zones went back to the old year", len(back))
}

func TestUnknownZone(t *testing.T) {
	// the last three are names to time.LoadLocation, on some machines
	for _, name := range []string{"America/Nowhere", "New York", "America/", "", "Local", "america/new_york"} {
		if _, err := Load(name); err == nil {
			t.Errorf("%q is a zone", name)
		}
	}
}

// TestEveryZone: in each zone, the year is that of the clock on the wall, which is UTC and the
// offset that the zone has at that moment. That holds around each new year too.
func TestEveryZone(t *testing.T) {
	if len(files()) < 500 {
		t.Fatalf("only %d zones", len(files()))
	}
	// no zone has a change before 1840, and after 2037 each year is like the last
	years := []int{-1, 0, 1, 9999, 10000}
	for year := 1840; year <= 2040; year++ {
		years = append(years, year)
	}
	for name := range files() {
		z, err := Load(name)
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		for _, year := range years {
			midnight := time.Date(year, 1, 1, 0, 0, 0, 0, time.UTC)
			for at := midnight.Add(-16 * time.Hour); at.Before(midnight.Add(16 * time.Hour)); at = at.Add(30 * time.Minute) {
				_, offset := at.In(z.loc).Zone()
				if got, want := z.Year(at), at.Add(time.Duration(offset)*time.Second).Year(); got != want {
					t.Errorf("%s: %s is in %d, want %d", name, at, got, want)
				}
			}
		}
	}
}
