package gen_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-apis/loom/gen"
	"github.com/go-apis/loom/sdl"
)

// TestStateShapeIsEmittedWithSnapshots: an aggregate with @snapshot has the
// schema's fingerprint in its def. One without stays byte-identical.
func TestStateShapeIsEmittedWithSnapshots(t *testing.T) {
	s, err := sdl.Parse(`service orders

aggregate Order @snapshot(5) {
  state { status: string tin: string @pii }
  command PlaceOrder -> OrderPlaced
  event OrderPlaced { status: string! }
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
	if _, err := gen.Generate(s, gen.Config{Dir: dir, Package: "orders", Module: "example.com/orders"}); err != nil {
		t.Fatal(err)
	}
	for _, a := range s.Aggregates {
		out, err := os.ReadFile(filepath.Join(dir, "loomgen", strings.ToLower(a.Name)+"_gen.go"))
		if err != nil {
			t.Fatal(err)
		}
		if got := strings.Contains(string(out), `"`+s.StateShape(a)+`"`); got != (a.Snapshot > 0) {
			t.Errorf("%s has its fingerprint: %t", a.Name, got)
		}
		if got := strings.Contains(string(out), "StateShape"); got != (a.Snapshot > 0) {
			t.Errorf("%s sets StateShape: %t", a.Name, got)
		}
	}
}
