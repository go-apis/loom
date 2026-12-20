package sdl

import (
	"strings"
	"testing"
)

func TestAggregateArchive(t *testing.T) {
	s, err := Parse(`service orders

aggregate Order @archive(90d) {
  state { status: string }
  command PlaceOrder -> OrderPlaced
  event OrderPlaced { status: string! }
}

aggregate Job @loop @archive("30d") {
  state { status: string }
  command StartJob -> JobStarted
  event JobStarted { status: string! }
}

aggregate Keep {
  state { status: string }
  command Hold -> Held
  event Held { status: string! }
}
`)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Validate(); err != nil {
		t.Fatal(err)
	}
	got := map[string]int{}
	for _, a := range s.Aggregates {
		got[a.Name] = a.ArchiveDays
	}
	if got["Order"] != 90 || got["Job"] != 30 || got["Keep"] != 0 {
		t.Fatalf("archive days = %v", got)
	}

	for name, args := range map[string]string{
		"no args":  `@archive`,
		"two args": `@archive(1d, 2d)`,
		"zero":     `@archive(0d)`,
		"bare":     `@archive(90)`,
		"weeks":    `@archive(2w)`,
		"hours":    `@archive(36h)`,
		"overflow": `@archive(106752d)`,
	} {
		src := "service m\n\naggregate X " + args + ` { state { a: string } command Do -> Done event Done { a: string } }`
		if _, err := Parse(src); err == nil || !strings.Contains(err.Error(), "@archive") {
			t.Errorf("%s: err = %v, want an @archive error", name, err)
		}
	}
}
