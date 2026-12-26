package gen_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/go-apis/loom/gen"
	"github.com/go-apis/loom/internal/project"
	"github.com/go-apis/loom/sdl"
)

// workflowSchema is one service, with and without versions.
func workflowSchema(loop, body, in, process, react string) string {
	return `service shop

aggregate Item @loop` + loop + ` {
` + body + `  deadline stale after 1d while phase in ("review")` + in + `
  agent triage { kind: "triage", deadline: 30m }` + in + `
  resource box { driver: "proc" }` + in + `
  state { phase: string }
  command Open { phase: string! } -> Opened
  command Note { phase: string! } -> Noted
  event Opened { phase: string! }
  event Noted { phase: string! }
}

process notify` + process + ` {
  on Opened -> Note
  effect capture
` + react + `}
`
}

func generateShop(t *testing.T, src string) (dir string, read func(name string) string) {
	t.Helper()
	s, err := sdl.Parse(src)
	if err != nil {
		t.Fatal(err)
	}
	dir = t.TempDir()
	if _, err := gen.Generate(s, gen.Config{Dir: dir, Package: "shop", Module: "example.com/shop"}); err != nil {
		t.Fatal(err)
	}
	return dir, func(name string) string {
		t.Helper()
		data, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		return string(data)
	}
}

// methodsIn are the methods whose names begin with one of the prefixes.
func methodsIn(src string) []string {
	var out []string
	for _, m := range regexp.MustCompile(`(?m)^(?:func \(\w+ \*\w+\) |\t)((?:Look|Migrate|On)\w+)\(ctx context\.Context`).FindAllStringSubmatch(src, -1) {
		out = append(out, m[1])
	}
	return out
}

// Once @v is declared every method that Loom generates for a look, a migration
// or a reaction names its version, in the interfaces and in the stubs, and the
// registry binds each version to its own.
func TestWorkflowVersionStubsNameTheirVersion(t *testing.T) {
	versioned := workflowSchema(" @v(2)",
		"  look @v(1)\n  look @v(3)\n  migrate @from(1) @to(2)\n", " @in(2, 1)",
		" @v(2)", "  react @v(1) {\n    on Opened -> Note\n    on Noted\n    effect charge @idempotent\n  }\n")
	dir, read := generateShop(t, versioned)
	looks := []string{"LookItemV1", "LookItemV2", "LookItemV3", "MigrateItemV1ToV2"}
	reactions := []string{"OnOpenedV2", "OnNotedV1", "OnOpenedV1"}
	for file, want := range map[string][]string{
		"look.go": looks, "loomgen/look_gen.go": looks,
		"notify.go": reactions, "loomgen/notify_process_gen.go": reactions,
	} {
		if got := methodsIn(read(file)); !slices.Equal(got, want) {
			t.Errorf("%s has the methods %v, want %v", file, got, want)
		}
	}

	// the registry says the same, run by the service itself
	if err := os.WriteFile(filepath.Join(dir, "registry_test.go"), []byte(registryTest), 0o644); err != nil {
		t.Fatal(err)
	}
	vetGenerated(t, dir, "example.com/shop")
	if !testing.Short() {
		run := exec.Command("go", "test", "./...")
		run.Dir, run.Env = dir, goEnv(t)
		if out, err := run.CombinedOutput(); err != nil {
			t.Fatalf("the generated service's test: %v\n%s", err, out)
		}
	}

	t.Run("another current version does not compile on the old look", func(t *testing.T) {
		if testing.Short() {
			t.Skip("compiles a service")
		}
		// the stubs are the owner's: a second generate leaves them alone
		s, err := sdl.Parse(workflowSchema(" @v(4)", "", "", "", ""))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(filepath.Join(dir, "registry_test.go")); err != nil {
			t.Fatal(err)
		}
		if _, err := gen.Generate(s, gen.Config{Dir: dir, Package: "shop", Module: "example.com/shop"}); err != nil {
			t.Fatal(err)
		}
		build := exec.Command("go", "build", "./...")
		build.Dir, build.Env = dir, goEnv(t)
		if out, err := build.CombinedOutput(); err == nil || !strings.Contains(string(out), "missing method LookItemV4") {
			t.Fatalf("built with %v:\n%s", err, out)
		}
	})

	t.Run("two loops cannot share a method", func(t *testing.T) {
		s, err := sdl.Parse(versioned + "aggregate ItemV2 @loop { state { x: string } command Go -> Gone event Gone { x: string } }\n")
		if err != nil {
			t.Fatal(err)
		}
		_, err = gen.Render(s, gen.Config{Dir: t.TempDir(), Package: "shop", Module: "example.com/shop"})
		if err == nil || !strings.Contains(err.Error(), "aggregates Item and ItemV2 both generate the method LookItemV2") {
			t.Fatalf("got %v", err)
		}
	})

	// a schema without versions generates what it did: the committed services,
	// which have loops, deadlines, agents, retries and effects, and the stubs,
	// which no check compares
	t.Run("undeclared", func(t *testing.T) {
		for _, name := range []string{"billing", "clock", "orders", "solo"} {
			p, err := project.ForGeneration(filepath.Join("..", "internal", "e2e", name), nil)
			if err != nil {
				t.Fatal(err)
			}
			cfg := gen.Config{
				Dir: p.Root, Package: p.Config.Package, GenDir: p.Config.Generated, Module: p.Config.Module, Layout: p.Config.Layout,
				Wire: p.Config.Wire, SplitGenerated: p.Config.SplitGenerated, Target: p.Config.Target,
			}
			if stale, missing, err := gen.Check(p.Schema, cfg); err != nil || len(stale)+len(missing) > 0 {
				t.Errorf("%s: stale %v, missing %v, %v", name, stale, missing, err)
			}
		}
		dir, read := generateShop(t, workflowSchema("", "", "", "", ""))
		for file, want := range map[string]string{"look.go": plainLook, "notify.go": plainNotify} {
			if got := read(file); got != want {
				t.Errorf("%s changed:\n%s", file, got)
			}
		}
		files, err := filepath.Glob(filepath.Join(dir, "loomgen", "*"))
		if err != nil || len(files) == 0 {
			t.Fatal(files, err)
		}
		for _, f := range files {
			src := read(filepath.Join("loomgen", filepath.Base(f)))
			for _, word := range []string{"Versions:", "def.Version", "Looks", "Migrations", "Carried"} {
				if strings.Contains(src, word) {
					t.Errorf("%s has %s", filepath.Base(f), word)
				}
			}
		}
	})
}

// registryTest runs in the generated service. Each stub says which it is by the
// method that panics.
const registryTest = `package shop

import (
	"context"
	"reflect"
	"runtime"
	"strings"
	"testing"

	"github.com/go-apis/loom"

	"example.com/shop/loomgen"
)

// stub is the method of this package that call reaches.
func stub(t *testing.T, call func()) (name string) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Error("no stub was called")
		}
		pcs := make([]uintptr, 32)
		frames := runtime.CallersFrames(pcs[:runtime.Callers(1, pcs)])
		for {
			f, more := frames.Next()
			for _, recv := range []string{"shop.(*Look).", "shop.(*Notify)."} {
				if _, m, ok := strings.Cut(f.Function, recv); ok {
					name = m
					return
				}
			}
			if !more {
				return
			}
		}
	}()
	call()
	return ""
}

func TestVersions(t *testing.T) {
	ctx, reg := context.Background(), NewRegistry()
	item, notify := reg.Aggregates[0], reg.Processes[0]
	if item.Version != 2 || notify.Version != 2 || len(item.Looks) != 3 || len(item.Migrations) != 1 || len(notify.Carried) != 1 {
		t.Fatalf("Item %+v, notify %+v", item, notify)
	}
	for want, call := range map[string]func(){
		"LookItemV2":        func() { _, _ = item.Look(ctx) },
		"LookItemV1":        func() { _, _ = item.Looks[1](ctx) },
		"LookItemV3":        func() { _, _ = item.Looks[3](ctx) },
		"MigrateItemV1ToV2": func() { _, _ = item.Migrations[0].Migrate(ctx) },
		"OnOpenedV2":        func() { _, _ = notify.React(ctx, &loom.Event{Data: &loomgen.Opened{}}) },
		"OnOpenedV1":        func() { _, _ = notify.Carried[0].React(ctx, &loom.Event{Data: &loomgen.Opened{}}) },
	} {
		if got := stub(t, call); got != want {
			t.Errorf("%s calls %s", want, got)
		}
	}
	if m := item.Migrations[0]; m.From != 1 || m.To != 2 {
		t.Errorf("migration %d to %d", m.From, m.To)
	}
	for what, got := range map[string][]int{"deadline": item.Deadlines[0].Versions, "agent": item.Agents[0].Versions, "resource": item.Resources[0].Versions} {
		if !reflect.DeepEqual(got, []int{1, 2}) {
			t.Errorf("the %s is for %v", what, got)
		}
	}
	c := notify.Carried[0]
	if c.Version != 1 || !reflect.DeepEqual(c.Events, []string{"Noted", "Opened"}) || !reflect.DeepEqual(c.Effects, []string{"charge"}) ||
		!reflect.DeepEqual(c.IdempotentEffects, []string{"charge"}) || len(c.Subs) != 2 {
		t.Errorf("carried %+v", c)
	}
	if !reflect.DeepEqual(notify.Events, []string{"Opened"}) || !reflect.DeepEqual(notify.Effects, []string{"capture"}) {
		t.Errorf("current %+v", notify)
	}
}
`

// plainLook and plainNotify are what loom generated before it knew versions.
const plainLook = `package shop

import (
	"context"

	"github.com/go-apis/loom"
)

// Look implements loomgen.Look — each @loop aggregate's recurring look.
// loom calls the aggregate's method on an interval and waits between
// calls (the wait is built in); return commands to dispatch, or none
// while there is nothing to do yet. Yours to edit.
type Look struct{}

func (l *Look) LookItem(ctx context.Context) (loom.Commands, error) {
	panic("not implemented")
}
`

const plainNotify = `package shop

import (
	"context"

	"github.com/go-apis/loom"

	"example.com/shop/loomgen"
)

// Notify implements loomgen.NotifyReactions. Yours to edit.
type Notify struct{}

func (h *Notify) OnOpened(ctx context.Context, evt *loom.Event, data *loomgen.Opened) (loom.Commands, error) {
	panic("not implemented")
}
`
