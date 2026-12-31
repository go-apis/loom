package gen_test

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-apis/loom/gen"
	"github.com/go-apis/loom/schema"
	"github.com/go-apis/loom/sdl"
)

// namesBase makes the three fields of Impl.
const namesBase = `service shop
aggregate Item @loop @v(2) {
  look @v(1)
  migrate @from(1) @to(2)
  agent triage { kind: "triage", deadline: 30m }
  resource box { driver: "proc" }
  state { phase: string }
  command Open @v(2) { phase: string! } -> Opened
  event Opened @v(2) { phase: string! }
}
upcast Opened @from(1)
upcast Open @from(1)
entity Board { phase: string }
`

func layouts() map[string]gen.Config {
	return map[string]gen.Config{
		"flat":              {},
		"folders":           {Layout: "folders"},
		"folders and wired": {Layout: "folders", Wire: "wire"},
	}
}

// Each declaration has its own method of Impl, also if its name is that of a
// field of Impl (a loop makes Look, upcasts make Upcasts and CommandUpcasts), of
// an aggregate or of another reactor, and if the name with its kind is taken
// too. It compiles in each layout, and NewRegistry finds each bound.
func TestEachDeclarationHasItsOwnBinding(t *testing.T) {
	if testing.Short() {
		t.Skip("compiles services")
	}
	for name, more := range map[string]string{
		"process look, policy upcasts": `
process look @v(2) {
  react @v(1) { on Opened }
}
policy upcasts { on Opened }
projection commandUpcasts -> Board @fold { on Opened }
`,
		"policy look, projection upcasts": `
policy look { on Opened }
projection upcasts -> Board @fold { on Opened }
process commandUpcasts { on Opened }
`,
		"aggregate Upcasts, projection look": `
aggregate Upcasts {
  state { a: string }
  command Lift -> Lifted
  event Lifted { a: string }
}
process upcasts { on Lifted }
projection look -> Board @fold { on Opened }
`,
		"a name with its kind is taken": `
process look @v(2) {
  react @v(1) { on Opened }
}
aggregate LookProcess { state { a: string } }
record LookProcess2 { state { a: string } }
policy upcasts { on Opened }
projection upcastsPolicy2 -> Board @fold { on Opened }
aggregate UpcastsPolicy {
  state { a: string }
  command Lift -> Lifted
  event Lifted { a: string }
}
`,
		"reactors named after an aggregate": `
process item { on Opened }
projection item -> Board @fold { on Opened }
projection itemProcess -> Board @fold { on Opened }
`,
		"a policy and a process named after an aggregate": `
process item { on Opened }
policy item { on Opened }
projection item -> Board @fold { on Opened }
projection itemPolicy -> Board @fold { on Opened }
`,
		"reactors of one name": `
process x { on Opened }
projection x -> Board @fold { on Opened }
policy look { on Opened }
process look { on Opened }
projection look -> Board @fold { on Opened }
process a_b { on Opened }
projection aB -> Board @fold { on Opened }
policy zz { on Opened }
projection Zz -> Board @fold { on Opened }
`,
		"one file for two stubs": `
process registry @v(2) {
  react @v(1) { on Opened }
}
process shipOrder { on Opened }
process shiporder { on Opened }
policy shiporder_2 { on Opened }
aggregate SHIPORDER {
  state { a: string }
  command Ship -> Shipped
  event Shipped { a: string }
}
`,
		"an owner without commands": `
aggregate AB { state { a: string } }
process a_b { on Opened }
record Bare { state { a: string } }
process bare { on Opened }
`,
		"record Upcasts": `
record Upcasts {
  state { a: string }
  command Lift { a: string }
}
`,
	} {
		for layout, cfg := range layouts() {
			t.Run(name+", "+layout, func(t *testing.T) {
				t.Parallel()
				s, err := sdl.Parse(namesBase + more)
				if err != nil {
					t.Fatal(err)
				}
				cfg.Dir, cfg.Package, cfg.Module = t.TempDir(), "shop", "example.com/shop"
				if _, err := gen.Generate(s, cfg); err != nil {
					t.Fatal(err)
				}
				imports, deps := "", ""
				if cfg.Wire != "" {
					imports, deps = "\n\n\t\"example.com/shop/wire\"", "wire.Deps{}"
				}
				if err := os.WriteFile(filepath.Join(cfg.Dir, "bound_test.go"), []byte(`package shop

import (
	"testing"`+imports+`
)

func TestEachIsBound(t *testing.T) { NewRegistry(`+deps+`) }
`), 0o644); err != nil {
					t.Fatal(err)
				}
				vetGenerated(t, cfg.Dir, "example.com/shop")
				run := exec.Command("go", "test", ".")
				run.Dir, run.Env = cfg.Dir, goEnv(t)
				if out, err := run.CombinedOutput(); err != nil {
					t.Fatalf("%v\n%s", err, out)
				}
			})
		}
	}
}

// Names that compiled in v0.223.0 stay, since the code of a service has them. The
// projection's Item is in another package than the process's, and its interface
// has another name.
func TestAProjectionBesideAProcessKeepsItsStub(t *testing.T) {
	s, err := sdl.Parse(namesBase + `
process item { on Opened }
projection Item -> Board @fold { on Opened }
`)
	if err != nil {
		t.Fatal(err)
	}
	cfg := gen.Config{Dir: t.TempDir(), Package: "shop", Module: "example.com/shop", Layout: "folders", Wire: "wire"}
	kept := filepath.Join(cfg.Dir, "projections", "item.go")
	if err := os.MkdirAll(filepath.Dir(kept), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(kept, []byte(`package projections

import (
	"github.com/go-apis/loom"

	"example.com/shop/loomgen"
)

type Item struct{}

var _ loomgen.ItemFolds = (*Item)(nil)

func (*Item) OnOpened(*loomgen.Board, *loom.Event, *loomgen.Opened) error { return nil }
`), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := gen.Generate(s, cfg); err != nil {
		t.Fatal(err)
	}
	vetGenerated(t, cfg.Dir, "example.com/shop")
}

// A known limit (ADR 0006): the checker accepts two reactors of one kind and one
// name, and their Go does not compile, since both get the same methods. They are
// one to the runner, which would keep one checkpoint for both, so they get no
// names that make them two.
func TestOneNameTwiceDoesNotCompile(t *testing.T) {
	s, err := sdl.Parse(namesBase + "process look { on Opened }\nprocess look { on Opened }")
	if err != nil {
		t.Fatalf("refused now, so take it off the list in ADR 0006: %v", err)
	}
	files, err := gen.Render(s, gen.Config{Dir: "shop", Package: "shop", Module: "example.com/shop"})
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, src := range files {
		n += strings.Count(string(src), "func (impl *Impl) LookProcess(")
	}
	if n != 2 {
		t.Errorf("LookProcess is declared %d times", n)
	}
}

// Two reactors, of which one takes a name of the other once that is gone from the schema: the code of the removed one stays in the
// service, and would run for the one that is left. v0.223.0 generates no Go that compiles for any of these pairs, in any layout, so each is refused.
// Each of them alone is fine. A pair that differs in case only has two Go names. v0.223.0 can build it, and each keeps its own code.
func TestARetiredHandlerIsNotTakenForAnother(t *testing.T) {
	parse := func(t *testing.T, more string) *schema.Schema {
		t.Helper()
		s, err := sdl.Parse(namesBase + more)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	const fold = "projection %s -> Board @fold { on Opened }"
	for layout, cfg := range layouts() {
		cfg.Package, cfg.Module = "shop", "example.com/shop"
		for _, pair := range [][2]string{
			{"process shipOrder", "process ship_order"},
			{"process Zz", "process zz"},
			{"policy shipOrder", "policy ship_order"},
			{"projection shipOrder", "projection ship_order"},
			{"policy x", "process x"},
			{"process look", "process lookProcess"},     // Look is a field
			{"policy upcasts", "process upcastsPolicy"}, // and so is Upcasts
			{"process item", "process itemProcess"},     // Item is an aggregate
			{"projection item", "projection itemProjection"},
			{"policy item", "process itemPolicy"},
		} {
			t.Run(fmt.Sprintf("%s: %s and %s", layout, pair[0], pair[1]), func(t *testing.T) {
				var decls []string
				for _, d := range pair {
					kind, name, _ := strings.Cut(d, " ")
					if kind == "projection" {
						decls = append(decls, fmt.Sprintf(fold, name))
					} else {
						decls = append(decls, d+" { on Opened }")
					}
				}
				for i, alone := range decls {
					cfg.Dir = t.TempDir()
					if _, err := gen.Generate(parse(t, alone), cfg); err != nil {
						t.Errorf("%s alone: %v", pair[i], err)
					}
				}
				for _, both := range []string{decls[0] + "\n" + decls[1], decls[1] + "\n" + decls[0]} {
					cfg.Dir = t.TempDir()
					_, err := gen.Generate(parse(t, both), cfg)
					if err == nil || !strings.Contains(err.Error(), pair[0]) || !strings.Contains(err.Error(), pair[1]) || !strings.Contains(err.Error(), "Rename one") {
						t.Errorf("answers %v", err)
					}
					if left, err := os.ReadDir(cfg.Dir); err != nil || len(left) > 0 {
						t.Errorf("it wrote %v, %v", left, err)
					}
				}
			})
		}
	}

	// The record has no command, so in the flat layout one type implements it and the first reactor of its name. That type, and not the method
	// that binds it, would pass from the policy to the process. With folders each kind has a package, and so a type of its own.
	t.Run("a policy and a process named after a record without commands", func(t *testing.T) {
		for layout, cfg := range layouts() {
			cfg.Dir, cfg.Package, cfg.Module = t.TempDir(), "shop", "example.com/shop"
			_, err := gen.Generate(parse(t, "record Bare { state { a: string } }\npolicy bare { on Opened }\nprocess bare { on Opened }"), cfg)
			if cfg.Layout == "folders" {
				if err != nil {
					t.Errorf("%s: %v", layout, err)
				}
			} else if err == nil || !strings.Contains(err.Error(), "policy bare and process bare") {
				t.Errorf("%s: answers %v", layout, err)
			}
		}
	})

	t.Run("a pair that differs in case", func(t *testing.T) {
		if testing.Short() {
			t.Skip("compiles a service")
		}
		cfg := gen.Config{Dir: t.TempDir(), Package: "shop", Module: "example.com/shop", Layout: "folders", Wire: "wire"}
		generate := func(more string) {
			t.Helper()
			if _, err := gen.Generate(parse(t, more), cfg); err != nil {
				t.Fatal(err)
			}
		}
		generate("process shipOrder { on Opened }\nprocess shiporder { on Opened }")
		stubs, err := filepath.Glob(filepath.Join(cfg.Dir, "processes", "*.go"))
		if err != nil || len(stubs) != 2 {
			t.Fatalf("stubs %v, %v", stubs, err)
		}
		for _, path := range stubs {
			code, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			name := "shiporder"
			if strings.Contains(string(code), "type ShipOrder ") {
				name = "shipOrder"
			}
			out := strings.Replace(string(code), "import (", "import (\n\t\"errors\"", 1)
			out = strings.ReplaceAll(out, `panic("not implemented")`, `return nil, errors.New("`+name+`")`)
			if err := os.WriteFile(path, []byte(out), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.WriteFile(filepath.Join(cfg.Dir, "bound_test.go"), []byte(`package shop

import (
	"testing"

	"github.com/go-apis/loom"

	"example.com/shop/loomgen"
	"example.com/shop/wire"
)

func TestEachRunsItsOwnCode(t *testing.T) {
	all := NewRegistry(wire.Deps{}).Processes
	if len(all) == 0 {
		t.Fatal("no process")
	}
	for _, p := range all {
		if _, err := p.React(t.Context(), &loom.Event{Type: "Opened", Data: &loomgen.Opened{}}); err == nil || err.Error() != p.Name {
			t.Errorf("%s ran the code of %v", p.Name, err)
		}
	}
}
`), 0o644); err != nil {
			t.Fatal(err)
		}
		runs := func(when string) {
			t.Helper()
			vetGenerated(t, cfg.Dir, cfg.Module)
			run := exec.Command("go", "test", ".")
			run.Dir, run.Env = cfg.Dir, goEnv(t)
			if out, err := run.CombinedOutput(); err != nil {
				t.Fatalf("%s: %v\n%s", when, err, out)
			}
		}
		runs("both")
		generate("process shiporder { on Opened }")
		runs("shipOrder is removed")
	})
}
