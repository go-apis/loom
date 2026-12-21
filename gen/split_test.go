package gen_test

import (
	"bytes"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/go-apis/loom/gen"
	"github.com/go-apis/loom/sdl"
)

func TestSplitGeneratedLayout(t *testing.T) {
	const src = `service shop
 enum Mode { open closed }
 setting limit: int @default(5)
 type Contact { email: string }
 entity User @table {
  email: string
  index (email)
 }
 series Visit @time(at) @dim(page) @retain(30d) {
   page: string!
   at: timestamp!
   count: int
 }
 `
	s, err := sdl.ParseFiles([]sdl.File{{Path: "shop.loom", Src: src}})
	if err != nil {
		t.Fatal(err)
	}
	cfg := gen.Config{Dir: t.TempDir(), Package: "shop", Module: "example.com/shop"}
	path := func(file string) string { return filepath.Join(cfg.Dir, "loomgen", file) }
	generate := func() {
		t.Helper()
		if _, err := gen.Generate(s, cfg); err != nil {
			t.Fatal(err)
		}
		if stale, missing, err := gen.Check(s, cfg); err != nil || len(stale)+len(missing) != 0 {
			t.Fatalf("check: %v %v %v", stale, missing, err)
		}
	}
	render := func() map[string][]byte {
		t.Helper()
		out, err := gen.Render(s, cfg)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	original := render()
	generate()
	cfg.SplitGenerated = true
	stale, missing, err := gen.Check(s, cfg)
	if err != nil || !slices.Equal(stale, []string{path("loom_gen.go"), path("shop_types_gen.go"), path("tables_gen.sql")}) || len(missing) != 7 {
		t.Fatalf("layout drift: %v %v %v", stale, missing, err)
	}
	// No partial layout transition if a new destination is user-owned.
	clash := path("table_user_gen.sql")
	if err := os.WriteFile(clash, []byte("-- user SQL"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := gen.Generate(s, cfg); err == nil || !strings.Contains(err.Error(), clash) {
		t.Fatalf("collision: %v", err)
	}
	if got, err := os.ReadFile(clash); err != nil || string(got) != "-- user SQL" {
		t.Fatalf("collision overwritten: %q %v", got, err)
	}
	if _, err := os.Stat(path("entity_user_types_gen.go")); !os.IsNotExist(err) {
		t.Fatalf("unexpected partial write: %v", err)
	}
	if err := os.Remove(clash); err != nil {
		t.Fatal(err)
	}
	generate()
	vetGenerated(t, cfg.Dir, cfg.Module)
	split := render()
	for name, want := range map[string]string{"setting_limit_types_gen.go": "SettingLimit", "enum_mode_types_gen.go": "type Mode string", "type_contact_types_gen.go": "type Contact struct", "entity_user_types_gen.go": "type User struct", "series_visit_types_gen.go": "type Visit struct", "table_user_gen.sql": "CREATE INDEX CONCURRENTLY", "series_visit_gen.sql": "PARTITION BY RANGE"} {
		if !bytes.Contains(split[path(name)], []byte(want)) {
			t.Errorf("%s missing %q", name, want)
		}
	}
	cfg.Target = "sqlite"
	sqlite := render()
	if raw := string(sqlite[path("table_user_gen.sql")]); !strings.Contains(raw, "CREATE INDEX") || strings.Contains(raw, "CONCURRENTLY") {
		t.Errorf("sqlite index: %s", raw)
	}
	if bytes.Contains(sqlite[path("series_visit_gen.sql")], []byte("PARTITION BY RANGE")) {
		t.Error("postgres partitions in sqlite")
	}
	cfg.Target = ""
	cfg.SplitGenerated = false
	generate()
	if !reflect.DeepEqual(original, render()) {
		t.Error("layout change modified original render")
	}
}

func TestSplitGeneratedOwnership(t *testing.T) {
	s := parsePerFile(t)
	cfg := gen.Config{Dir: t.TempDir(), Package: "shop", Module: "example.com/shop", SplitGenerated: true}
	out, err := gen.Render(s, cfg)
	if err != nil {
		t.Fatal(err)
	}
	for name, token := range map[string]string{"event_shared_types_gen.go": "type Shared struct", "cart_gen.go": "type ItemAdded struct", "entity_cart_view_types_gen.go": "func (s *CartView) Fold("} {
		if !bytes.Contains(out[filepath.Join(cfg.Dir, "loomgen", name)], []byte(token)) {
			t.Errorf("%s missing %s", name, token)
		}
	}
	if _, err := gen.Generate(s, cfg); err != nil {
		t.Fatal(err)
	}
	vetGenerated(t, cfg.Dir, cfg.Module)
}

func TestSplitGeneratedCollisions(t *testing.T) {
	s, err := sdl.Parse("service shop\ntype URL { x: int }\ntype Url { y: int }\n")
	if err != nil {
		t.Fatal(err)
	}
	cfg := gen.Config{Module: "example.com/shop", SplitGenerated: true}
	out, err := gen.Render(s, cfg)
	if err != nil {
		t.Fatal(err)
	}
	for file, decl := range map[string]string{"type_url_types_gen.go": "type URL struct", "type_url_2_types_gen.go": "type Url struct"} {
		if !bytes.Contains(out[filepath.Join("loomgen", file)], []byte(decl)) {
			t.Errorf("%s missing %s", file, decl)
		}
	}
}
