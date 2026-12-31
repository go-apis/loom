// Package zone tells in which calendar year a moment falls in a time zone.
//
// It carries the IANA time zone database and never looks at the machine's own, which may be
// of another version, or not there. So every process of one version of Loom gives the same
// year. zoneinfo.zip is lib/time/zoneinfo.zip of the Go distribution, release 2025c of the
// database, which is in the public domain. To update it, copy that of a newer Go here.
package zone

import (
	"archive/zip"
	_ "embed"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"
)

//go:embed zoneinfo.zip
var data string

// files are the zones by their names.
var files = sync.OnceValue(func() map[string]*zip.File {
	r, err := zip.NewReader(strings.NewReader(data), int64(len(data)))
	if err != nil {
		panic("loom: the time zones that it carries: " + err.Error())
	}
	out := map[string]*zip.File{}
	for _, f := range r.File {
		if !strings.HasSuffix(f.Name, "/") {
			out[f.Name] = f
		}
	}
	return out
})

var loaded sync.Map // of *Zone, by name

// Zone is a time zone of the IANA list.
type Zone struct{ loc *time.Location }

// Load finds a zone by its name, such as America/New_York.
func Load(name string) (*Zone, error) {
	if z, ok := loaded.Load(name); ok {
		return z.(*Zone), nil
	}
	f := files()[name]
	if f == nil {
		return nil, fmt.Errorf("%q is no time zone of the IANA list, such as America/New_York", name)
	}
	r, err := f.Open()
	if err != nil {
		return nil, err
	}
	defer r.Close()
	raw, err := io.ReadAll(r)
	if err != nil {
		return nil, err
	}
	loc, err := time.LoadLocationFromTZData(name, raw)
	if err != nil {
		return nil, err
	}
	z, _ := loaded.LoadOrStore(name, &Zone{loc})
	return z.(*Zone), nil
}

// Year is the year on the calendar there at that moment, by the offset that the zone has then.
// Where the clocks were put back over the new year, the hour that came twice is in the old
// year again.
func (z *Zone) Year(at time.Time) int { return at.In(z.loc).Year() }

// EarliestYear is the earliest year that the moment or any later one has there. It is that of
// the moment, except shortly before the clocks are put back over the new year: then it is the
// one that they go back to. No zone goes back to a year at a later change than its next one.
//
// The end of the period counts only if it is after the moment: for a zone with a yearly rule,
// Go takes each year to have 365 days, so on the last day of a leap year it gives an end that
// is past already, and may be in the old year.
func (z *Zone) EarliestYear(at time.Time) int {
	year := z.Year(at)
	if _, end := at.In(z.loc).ZoneBounds(); end.After(at) {
		year = min(year, z.Year(end))
	}
	return year
}
