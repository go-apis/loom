package sdl

import (
	"slices"
	"strings"
	"testing"
)

// @compress and @rollup: parsed onto the series, validated
// against @retain and the rollup units, refused anywhere else.
func TestSeriesCompressAndRollup(t *testing.T) {
	src := `service metrics

series Price @time(at) @dim(product) @retain(400d) @compress(36h) @rollup(hour, day) {
  product: string!
  at:      timestamp!
  cents:   int!
}

series Plain @time(at) @dim(k) {
  k:  string!
  at: timestamp!
}
`
	s, err := Parse(src)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, sr := range s.Series {
		switch sr.Name {
		case "Price":
			if sr.CompressDays != 2 || !slices.Equal(sr.Rollups, []string{"hour", "day"}) {
				t.Fatalf("Price: compress %d rollups %v", sr.CompressDays, sr.Rollups)
			}
		case "Plain":
			if sr.CompressDays != 0 || len(sr.Rollups) != 0 {
				t.Fatalf("Plain: compress %d rollups %v", sr.CompressDays, sr.Rollups)
			}
		}
	}

	for name, c := range map[string]struct{ src, want string }{
		"compress two args":     {`series X @time(at) @dim(k) @compress(1d, 2d) { k: string! at: timestamp! }`, "compress"},
		"compress zero":         {`series X @time(at) @dim(k) @compress(0d) { k: string! at: timestamp! }`, "compress"},
		"empty rollup":          {`series X @time(at) @dim(k) @rollup { k: string! at: timestamp! }`, "rollup"},
		"compress bad":          {`series X @time(at) @dim(k) @compress(7x) { k: string! at: timestamp! }`, "compress"},
		"compress on aggregate": {`aggregate X @compress(7d) { state { a: string } command Do {} -> Done event Done { a: string } }`, "compress"},
	} {
		if _, err := Parse("service m\n\n" + c.src); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: err = %v, want a @%s error", name, err, c.want)
		}
	}

	for name, c := range map[string]struct{ src, want string }{
		"compress past retain": {`series X @time(at) @dim(k) @retain(30d) @compress(30d) { k: string! at: timestamp! }`, "under @retain"},
		"rollup unit":          {`series X @time(at) @dim(k) @rollup(month) { k: string! at: timestamp! }`, "not a rollup unit"},
		"rollup twice":         {`series X @time(at) @dim(k) @rollup(day, day) { k: string! at: timestamp! }`, "twice"},
	} {
		s, err := Parse("service m\n\n" + c.src)
		if err == nil {
			err = s.Validate()
		}
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: validate = %v, want %q", name, err, c.want)
		}
	}
}

func TestSeriesCompressAndRollupExplicitKey(t *testing.T) {
	for _, tc := range []struct {
		name, directives, want string
	}{
		{"key alone", "@key(sample_id)", ""},
		{"key and retention", "@key(sample_id) @retain(30d)", ""},
		{"key and rollup", "@key(sample_id) @rollup(day)", "@rollup cannot be used with @key"},
		{"compress and key", "@compress(7d) @key(sample_id)", "@compress cannot be used with @key"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Parse("service metrics\nseries Sample @time(at) @dim(route) " + tc.directives + " { route: string! sample_id: int! at: timestamp! }")
			if tc.want == "" {
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Parse() = %v, want %q", err, tc.want)
			}
		})
	}
}
