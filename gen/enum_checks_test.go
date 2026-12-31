package gen_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-apis/loom/gen"
	"github.com/go-apis/loom/sdl"
)

// A command's Validate looks into the types it takes: lists of lists, lists
// with nulls, a type that holds itself, and one that the command may leave out.
func TestNestedEnumChecks(t *testing.T) {
	s, err := sdl.Parse(`service s
enum Tone { low high }
type Node { tone: Tone!  kids: [Node]  maybe: [Tone?] }
type Plain { name: string! }
type Untaken { tone: Tone! }
aggregate Tree {
  state { n: int }
  command Grow { root: Node  top: Node!  last: Node?  grid: [[Node]]  tones: [[Tone]]  plain: Plain } -> Grown
  event Grown { n: int }
}
`)
	if err != nil {
		t.Fatal(err)
	}
	for _, split := range []bool{false, true} {
		dir := t.TempDir()
		if _, err := gen.Generate(s, gen.Config{Dir: dir, Package: "s", Module: "example.com/s", SplitGenerated: split}); err != nil {
			t.Fatal(err)
		}
		files, _ := filepath.Glob(filepath.Join(dir, "loomgen", "*.go"))
		var all strings.Builder
		for _, f := range files {
			src, err := os.ReadFile(f)
			if err != nil {
				t.Fatal(err)
			}
			all.Write(src)
		}
		for _, want := range []string{
			"func loomCheck_Node(v Node) error", "for i, v := range v.Kids", "if v != nil && !v.Valid()",
			"!reflect.ValueOf(c.Root).IsZero()", "loomCheck_Node(c.Top)", "loomCheck_Node(*c.Last)",
			`fmt.Errorf("grid[%d][%d].%w", i, i1, err)`, `fmt.Errorf("tones[%d] must hold Tone values", i)`,
		} {
			if !strings.Contains(all.String(), want) {
				t.Errorf("split %v: no %s in:\n%s", split, want, all.String())
			}
		}
		for _, not := range []string{"loomCheck_Plain", "loomCheck_Untaken"} {
			if strings.Contains(all.String(), not) {
				t.Errorf("split %v: %s is of no use", split, not)
			}
		}
		vetGenerated(t, dir, "example.com/s")
	}
}
