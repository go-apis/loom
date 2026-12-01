package e2e_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/go-apis/loom/gen"
	"github.com/go-apis/loom/schema"
	"github.com/go-apis/loom/sdl"
)

// unindexedFixtureSchema declares one @table entity, OrderSummary, the
// same shape internal/e2e/orders/schema/orders.loom uses: a hand-written
// index on customer_id, and a declared query (ADR 0011) on status,
// newest first — so a read matching either is covered, and a read
// naming any other filter/order combination is not.
const unindexedFixtureSchema = `service widgets

aggregate Order {
  state {
    status: string
  }
  command PlaceOrder {
    status: string!
  } -> OrderPlaced
}

event OrderPlaced {
  status: string!
}

entity OrderSummary @table {
  status: string
  customer_id: string
  total_cents: int
  index (service, namespace, customer_id, updated_at desc nulls last)
  query (status, updated_at desc nulls last)
}

projection orderSummary -> OrderSummary {
  on OrderPlaced
}
`

// unindexedFixture writes a service directory — go.mod, loom.yml, the
// schema above, and goSrc as its one hand-written Go file — and parses
// the schema the way loom generate --check does.
func unindexedFixture(t *testing.T, goSrc string) (dir string, s *schema.Schema) {
	t.Helper()
	dir = t.TempDir()
	write := func(rel, content string) {
		p := filepath.Join(dir, rel)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("go.mod", "module example.com/widgets\n\ngo 1.22\n")
	write("loom.yml", "schema: schema\n")
	write("schema/widgets.loom", unindexedFixtureSchema)
	write("reader.go", goSrc)
	s, err := sdl.ParseDir(filepath.Join(dir, "schema"))
	if err != nil {
		t.Fatal(err)
	}
	return dir, s
}

// TestUnindexedReadFlagged: a hand-written list read filtering on
// status but ordered by total_cents matches neither OrderSummary's
// hand-written index (customer_id, updated_at) nor its declared query
// (status, updated_at) — the filter is the query's, but the order
// column isn't — so it is reported by file:line, with a `query (...)`
// line that would cover it.
func TestUnindexedReadFlagged(t *testing.T) {
	const src = `package widgets

import (
	"context"

	"github.com/go-apis/loom"
)

func readExpensiveFirst(ctx context.Context, cli *loom.Client) ([]loom.Row, error) {
	return cli.QueryEntities(ctx, "OrderSummary", loom.Query{
		Namespace: "default",
		Filters:   []loom.Filter{{Field: "status", Op: "eq", Value: "placed"}},
		OrderBy:   "-total_cents",
	})
}
`
	dir, s := unindexedFixture(t, src)
	reads, err := gen.UnindexedReads(s, dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(reads) != 1 {
		t.Fatalf("want 1 unindexed read, got %d: %+v", len(reads), reads)
	}
	r := reads[0]
	wantFile := filepath.Join(dir, "reader.go")
	if r.File != wantFile {
		t.Fatalf("file = %q, want %q", r.File, wantFile)
	}
	if r.Line == 0 {
		t.Fatal("line not set")
	}
	if r.Entity != "OrderSummary" {
		t.Fatalf("entity = %q, want OrderSummary", r.Entity)
	}
	if got, want := r.Suggestion(), "query (status, total_cents desc nulls last)"; got != want {
		t.Fatalf("suggestion = %q, want %q", got, want)
	}
}

// TestCoveredReadNotFlagged: a hand-written list read matching
// OrderSummary's declared `query (status, updated_at desc nulls last)`
// line exactly — the same filter and order direction the query line
// itself names — reports no uncovered read.
func TestCoveredReadNotFlagged(t *testing.T) {
	const src = `package widgets

import (
	"context"

	"github.com/go-apis/loom"
)

func readByStatus(ctx context.Context, cli *loom.Client) ([]loom.Row, error) {
	return cli.QueryEntities(ctx, "OrderSummary", loom.Query{
		Namespace: "default",
		Filters:   []loom.Filter{{Field: "status", Op: "eq", Value: "placed"}},
		OrderBy:   "-updated_at",
	})
}
`
	dir, s := unindexedFixture(t, src)
	reads, err := gen.UnindexedReads(s, dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(reads) != 0 {
		t.Fatalf("want no unindexed reads, got %+v", reads)
	}
}
