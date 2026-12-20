package gen_test

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/go-apis/loom/gen"
	"github.com/go-apis/loom/sdl"
)

// TestArchiveDaysEmittedOnlyWhenSet: @archive lands on the generated
// AggregateDef, and an aggregate without it generates no ArchiveDays line,
// so existing generated files stay byte-identical.
func TestArchiveDaysEmittedOnlyWhenSet(t *testing.T) {
	s, err := sdl.Parse(`service orders

aggregate Order @archive(90d) {
  state { status: string }
  command PlaceOrder -> OrderPlaced
  event OrderPlaced { status: string! }
}

aggregate Job @loop @archive(7d) {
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
	dir := t.TempDir()
	cfg := gen.Config{Dir: dir, Package: "orders", Module: "example.com/orders"}
	if _, err := gen.Generate(s, cfg); err != nil {
		t.Fatal(err)
	}
	var all strings.Builder
	err = filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(p, ".go") {
			return err
		}
		b, err := os.ReadFile(p)
		all.Write(b)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	out := all.String()
	for _, want := range []string{`ArchiveDays:\s+90,`, `ArchiveDays:\s+7,`} {
		if !regexp.MustCompile(want).MatchString(out) {
			t.Errorf("generated code missing %s", want)
		}
	}
	if n := strings.Count(out, "ArchiveDays:"); n != 2 {
		t.Errorf("ArchiveDays emitted %d times, want 2 (Keep must have none)", n)
	}
}
