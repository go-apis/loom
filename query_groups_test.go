package loom

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// QueryEntityGroups must return, per value, exactly what QueryEntities
// returns with the extra via filter — on both stores, for document
// entities and (PostgreSQL) typed tables — in one statement per chunk.

type ljChild struct {
	Parent string `json:"parent"`
	Rank   *int   `json:"rank,omitempty"`
	Kind   string `json:"kind"`
	Name   string `json:"name"`
}

type ljState struct {
	Parent string `json:"parent"`
}

func (*ljState) Fold(string, any) error { return nil }

func ljRegistry(typed bool) *Registry {
	reg := &Registry{Service: "listjoins", Projections: []*ProjectionDef{
		{Name: "children", Entity: "Child", NewState: func() EntityState { return &ljState{} }},
	}}
	if typed {
		reg.Projections = append(reg.Projections, &ProjectionDef{Name: "items", Entity: "Item", NewState: func() EntityState { return &ljState{} }})
		reg.Tables = []*TableDef{{
			Entity: "Item",
			Name:   "loom_t_listjoins_item",
			DDL: `CREATE TABLE IF NOT EXISTS loom_t_listjoins_item (
	service    text NOT NULL,
	namespace  text NOT NULL,
	id         uuid NOT NULL,
	"parent" uuid,
	"rank" bigint,
	"kind" text,
	"name" text,
	updated_at timestamptz NOT NULL DEFAULT now(),
	PRIMARY KEY (service, namespace, id)
);`,
			Columns: []TableColumn{{Name: "parent", Type: "uuid"}, {Name: "rank", Type: "bigint"}, {Name: "kind", Type: "text"}, {Name: "name", Type: "text"}},
			Values:  func(EntityState) []any { return nil },
		}}
	}
	return reg
}

func ljClient(t *testing.T, store string, tracer pgx.QueryTracer) *Client {
	t.Helper()
	cfg := Config{Registry: ljRegistry(true), Generation: -1}
	if store == "sqlite" {
		cfg.SQLitePath = filepath.Join(t.TempDir(), "listjoins.db")
	} else {
		cfg.DB = checkpointPG(t, tracer)
	}
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if store == "sqlite" {
		t.Cleanup(func() { _ = c.db.(*sqliteStorage).db.Close() })
	}
	if err := c.Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	return c
}

// ljSeed writes the same children into the document store and, when
// typed, the typed table; returns the parent ids.
func ljSeed(t *testing.T, c *Client, typed bool) []string {
	t.Helper()
	ctx := context.Background()
	p := []string{uuid.NewString(), uuid.NewString(), uuid.NewString()}
	r := func(n int) *int { return &n }
	type seed struct {
		ns string
		ljChild
	}
	seeds := []seed{
		{"ns", ljChild{p[0], r(3), "x", "alpha"}},
		{"ns", ljChild{p[0], r(1), "y", "Beta"}},
		{"ns", ljChild{p[0], r(3), "x", "gamma"}}, // rank tie
		{"ns", ljChild{p[0], nil, "x", "delta"}},  // no rank: NULLS LAST
		{"ns", ljChild{p[0], r(10), "y", "bob"}},  // text order "10" < "3"
		{"ns", ljChild{p[1], r(2), "x", "epsilon"}},
		{"other", ljChild{p[0], r(1), "x", "foreign"}}, // same parent, other namespace
	}
	for i, s := range seeds {
		id := fmt.Sprintf("00000000-0000-0000-0000-%012d", i+1)
		at := time.Unix(100+int64(i/2), 123456000).UTC() // ties on updated_at
		raw, err := json.Marshal(s.ljChild)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.db.Exec(ctx, `INSERT INTO loom_entities(service,namespace,entity_type,id,updated_at,data) VALUES($1,$2,'Child',$3,$4,$5)`,
			c.reg.Service, s.ns, id, at, raw); err != nil {
			t.Fatal(err)
		}
		if typed {
			if _, err := c.db.Exec(ctx, `INSERT INTO loom_t_listjoins_item(service,namespace,id,parent,rank,kind,name,updated_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8)`,
				c.reg.Service, s.ns, id, s.Parent, s.Rank, s.Kind, s.Name, at); err != nil {
				t.Fatal(err)
			}
		}
	}
	return p
}

var ljQueries = map[string]Query{
	"default":     {Namespace: "ns"},
	"rank-limit":  {Namespace: "ns", OrderBy: "rank", Limit: 2},
	"desc-fields": {Namespace: "ns", OrderBy: "-rank", Fields: []string{"rank", "name", "id"}},
	"filter":      {Namespace: "ns", Filters: []Filter{{Field: "kind", Value: "x"}}, OrderBy: "name"},
	"like":        {Namespace: "ns", Filters: []Filter{{Field: "name", Op: "like", Value: "B"}}},
	"all-ns":      {AllNamespaces: true, Limit: 3},
	"other-ns":    {Namespace: "other"},
}

func ljCompare(t *testing.T, c *Client, entity string, values []string, q Query) {
	t.Helper()
	ctx := context.Background()
	got, err := c.QueryEntityGroups(ctx, entity, "parent", values, q)
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range values {
		rows, ok := got[v]
		if !ok {
			t.Fatalf("value %s missing from result", v)
		}
		fq := q
		fq.Filters = append(append([]Filter(nil), q.Filters...), Filter{Field: "parent", Value: v})
		want, err := c.QueryEntities(ctx, entity, fq)
		if err != nil {
			t.Fatal(err)
		}
		if len(rows) != len(want) {
			t.Fatalf("value %s: %d rows, QueryEntities %d", v, len(rows), len(want))
		}
		for i := range want {
			g, w := rows[i], want[i]
			if g.ID != w.ID || g.Namespace != w.Namespace || !g.UpdatedAt.Equal(w.UpdatedAt) {
				t.Fatalf("value %s row %d: got %s/%s/%s, want %s/%s/%s", v, i, g.Namespace, g.ID, g.UpdatedAt, w.Namespace, w.ID, w.UpdatedAt)
			}
			var gd, wd any
			if err := json.Unmarshal(g.Data, &gd); err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(w.Data, &wd); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(gd, wd) {
				t.Fatalf("value %s row %d: data %s, want %s", v, i, g.Data, w.Data)
			}
		}
	}
}

func TestQueryEntityGroupsMatchesQueryEntities(t *testing.T) {
	for _, store := range []string{"sqlite", "postgres"} {
		t.Run(store, func(t *testing.T) {
			typed := true
			c := ljClient(t, store, nil)
			p := ljSeed(t, c, typed)
			// duplicates, a value with no children, a value that matches
			// nothing anywhere
			values := []string{p[0], p[1], p[0], p[2], uuid.NewString()}
			entities := []string{"Child"}
			if typed {
				entities = append(entities, "Item")
			}
			for _, entity := range entities {
				for name, q := range ljQueries {
					t.Run(entity+"/"+name, func(t *testing.T) { ljCompare(t, c, entity, values, q) })
				}
			}
			if typed {
				// another spelling of a uuid key shares the canonical rows
				got, err := c.QueryEntityGroups(context.Background(), "Item", "parent", []string{p[0], strings.ToUpper(p[0])}, Query{Namespace: "ns"})
				if err != nil {
					t.Fatal(err)
				}
				if len(got[p[0]]) != 5 || len(got[strings.ToUpper(p[0])]) != 5 {
					t.Fatalf("spellings: %d and %d rows, want 5 each", len(got[p[0]]), len(got[strings.ToUpper(p[0])]))
				}
			}
			if _, err := c.QueryEntityGroups(context.Background(), "Child", "parent", values, Query{Namespace: "ns", After: &Cursor{}}); err == nil {
				t.Fatal("After accepted")
			}
			if _, err := c.QueryEntityGroups(context.Background(), "Nope", "parent", values, Query{Namespace: "ns"}); err == nil {
				t.Fatal("unknown entity accepted")
			}
		})
	}
}

// One statement per chunk of values, however many parents.
func TestQueryEntityGroupsStatements(t *testing.T) {
	counter := &statementCounter{}
	c := ljClient(t, "postgres", counter)
	p := ljSeed(t, c, true)
	for _, entity := range []string{"Child", "Item"} {
		values := append([]string(nil), p...)
		count := func() int {
			counter.mu.Lock()
			defer counter.mu.Unlock()
			n := 0
			for _, s := range counter.sqls {
				if strings.Contains(s, "loom_rn") {
					n++
				}
			}
			counter.sqls = nil
			return n
		}
		count()
		ljCompare(t, c, entity, values, Query{Namespace: "ns"})
		if n := count(); n != 1 {
			t.Fatalf("%s: %d grouped statements for %d values, want 1", entity, n, len(values))
		}
		for len(values) < groupChunk+10 {
			values = append(values, uuid.NewString())
		}
		ljCompare(t, c, entity, values, Query{Namespace: "ns", OrderBy: "rank"})
		if n := count(); n != 2 {
			t.Fatalf("%s: %d grouped statements for %d values, want 2", entity, n, len(values))
		}
	}
}

// Values whose filter compares typed fall back to QueryEntities.
func TestGroupBatchable(t *testing.T) {
	id := uuid.New()
	for _, tc := range []struct {
		typed   bool
		typ, v  string
		key     string
		batched bool
	}{
		{false, "", "abc", "abc", true},
		{false, "", "42", "", false},
		{false, "", "1e3", "", false},
		{false, "", "true", "", false},
		{true, "text", "42", "42", true},
		{true, "uuid", strings.ToUpper(id.String()), id.String(), true},
		{true, "uuid", "nope", "", false},
		{true, "bigint", "42", "", false},
	} {
		key, ok := groupBatchable(tc.typed, tc.typ, tc.v)
		if ok != tc.batched || key != tc.key {
			t.Fatalf("groupBatchable(%v, %q, %q) = %q, %v", tc.typed, tc.typ, tc.v, key, ok)
		}
	}
}
