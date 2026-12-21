package gen_test

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/go-apis/loom/gen"
	"github.com/go-apis/loom/sdl"
)

func TestEnumExtensionFiles(t *testing.T) {
	dir := t.TempDir()
	cfg := gen.Config{Dir: dir, Package: "shop", Module: "example.com/shop", SplitGenerated: true}
	home := sdl.File{Path: filepath.Join(dir, "schema/00.loom"), Src: `service shop
 enum Status { pending approved }
 setting status: Status @default(pending)
 `}
	a := sdl.File{Path: filepath.Join(dir, "schema/a/action.loom"), Src: "enum Status += { archived }\nenum Status += { closed }"}
	b := sdl.File{Path: filepath.Join(dir, "schema/b/action.loom"), Src: "enum Status += { rejected reopened }"}
	render := func(ext ...sdl.File) map[string][]byte {
		t.Helper()
		s, err := sdl.ParseFiles(append([]sdl.File{home}, ext...))
		if err != nil {
			t.Fatal(err)
		}
		out, err := gen.Render(s, cfg)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	base, left, right, both := render(), render(a), render(b), render(a, b)
	for path, body := range base {
		if !bytes.Equal(body, left[path]) || !bytes.Equal(body, right[path]) || !bytes.Equal(body, both[path]) {
			t.Errorf("branch changed %s", filepath.Base(path))
		}
	}
	if len(both) != len(base)+2 || len(left) != len(base)+1 || len(right) != len(base)+1 {
		t.Fatal("expected one additional file per contributing source")
	}
	for path, body := range both {
		if !bytes.Equal(body, left[path]) && !bytes.Equal(body, right[path]) {
			t.Errorf("merge requires regeneration: %s", path)
		}
		if bytes.Contains(body, []byte(dir)) {
			t.Error("absolute checkout path leaked")
		}
	}
	if !reflect.DeepEqual(both, render(a, b)) {
		t.Fatal("nondeterministic extension files")
	}
	s, err := sdl.ParseFiles([]sdl.File{home, a, b})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := gen.Generate(s, cfg); err != nil {
		t.Fatal(err)
	}
	if !testing.Short() {
		source := `package loomgen

import (
	"slices"
	"testing"
)

func TestMerged(t *testing.T) {
	want := []string{"pending", "approved", "archived", "closed", "rejected", "reopened"}
	for _, v := range []Status{StatusPending, StatusApproved, StatusArchived, StatusClosed, StatusRejected, StatusReopened} {
		if !v.Valid() {
			t.Fatal(v)
		}
	}
	if Status("unknown").Valid() {
		t.Fatal("invalid accepted")
	}
	for i := 0; i < 2; i++ {
		r := NewRegistry(Impl{})
		if len(r.Enums) != 1 || len(r.Settings) != 1 || !slices.Equal(r.Enums[0].Values, want) || !slices.Equal(r.Settings[0].Values, want) {
			t.Fatal("wrong registry contents", r.Enums[0].Values, r.Settings[0].Values)
		}
		r.Enums[0].Values[0] = "mutated"
		if r.Settings[0].Values[0] != "pending" {
			t.Fatal("aliased setting")
		}
	}
}
`
		if err := os.WriteFile(filepath.Join(dir, "loomgen", "merged_test.go"), []byte(source), 0644); err != nil {
			t.Fatal(err)
		}
		vetGenerated(t, dir, cfg.Module)
		run := exec.Command("go", "test", "./loomgen", "-count=1")
		run.Dir, run.Env = dir, goEnv(t)
		if out, err := run.CombinedOutput(); err != nil {
			t.Fatalf("%v: %s", err, out)
		}
	}
	cfg.SplitGenerated = false
	flat := render(a, b)
	if len(flat) != 3 || !strings.Contains(string(flat[filepath.Join(dir, "loomgen", "00_types_gen.go")]), "StatusRejected") {
		t.Fatal("grouped layout should keep values in the home")
	}
	result, err := gen.Generate(s, cfg)
	if err != nil || len(result.Removed) != 4 {
		t.Fatalf("switching layouts should clean up home, setting and both extension files: %v %v", result, err)
	}
}

func TestEnumExtensionFilesValidation(t *testing.T) {
	cfg := gen.Config{Module: "example.com/shop", SplitGenerated: true}
	s, err := sdl.Parse("service shop\nenum Name { first_name }\nenum Name += { firstName }\n")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := gen.Render(s, cfg); err == nil || !strings.Contains(err.Error(), "NameFirstName") {
		t.Fatalf("constant collision: %v", err)
	}
	s, err = sdl.Parse("service shop\nenum Parts { one }\nenum Parts += { two }\n")
	if err != nil {
		t.Fatal(err)
	}
	s.Enums[0].Extensions[0].Start = 99
	if _, err := gen.Render(s, cfg); err == nil {
		t.Fatal("accepted out-of-range extension metadata")
	}
}
