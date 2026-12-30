package gen_test

import (
	"os"
	"path/filepath"
	"regexp"
	"testing"

	"github.com/go-apis/loom/gen"
	"github.com/go-apis/loom/sdl"
)

// A schedule's time of day reaches the generated registry, midnight too.
func TestProductGapG59(t *testing.T) {
	dir := t.TempDir()
	s, err := sdl.Parse(`service s
aggregate Watch {
  state { n: int }
  command Tick -> Ticked
  event Ticked { n: int! }
}
schedule midnight every 1d at 00:00 -> Tick @in(p)
schedule morning every 1d at 06:30 -> Tick @in(p)
schedule plain every 1d -> Tick @in(p)
`)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := gen.Generate(s, gen.Config{Dir: dir, Package: "s", Module: "example.com/s"}); err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]string{
		"midnight": `Daily:\s+true,\s+At:\s+0,\s+// at 00:00 UTC`,
		"morning":  `Daily:\s+true,\s+At:\s+23400000000000,\s+// at 06:30 UTC`,
		"plain":    "",
	} {
		src, err := os.ReadFile(filepath.Join(dir, "loomgen", name+"_schedule_gen.go"))
		if err != nil {
			t.Fatal(err)
		}
		if want == "" {
			if regexp.MustCompile(`Daily:|At:`).Match(src) {
				t.Errorf("%s has a time of day:\n%s", name, src)
			}
		} else if !regexp.MustCompile(want).Match(src) {
			t.Errorf("%s: no %s in:\n%s", name, want, src)
		}
	}
	vetGenerated(t, dir, "example.com/s")
}
