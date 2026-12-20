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
)

// SQLite @table coverage on a real file: an aggregate mirror and a
// projection table, migrated twice, written by Dispatch and batch folds,
// read by Entity and QueryEntities (filters, ordering, keyset pages),
// then grown additively, drift-checked, and backfilled.

type sqtState struct {
	Name  string    `json:"name"`
	N     int64     `json:"n"`
	Score float64   `json:"score"`
	Done  bool      `json:"done"`
	Ref   uuid.UUID `json:"ref"`
	At    time.Time `json:"at"`
	Tags  []string  `json:"tags"`
	Opt   *string   `json:"opt"`
}

func (s *sqtState) Fold(_ string, data any) error {
	*s = sqtState(*data.(*sqtSet))
	return nil
}

type sqtSet sqtState

func (*sqtSet) LoomEvent() string { return "Set" }

type sqtSetThing struct {
	NS    string
	ID    uuid.UUID
	State sqtState
}

func (c *sqtSetThing) CommandTarget() (string, uuid.UUID) { return c.NS, c.ID }
func (*sqtSetThing) LoomCommand() string                  { return "SetThing" }

var sqtColumns = []TableColumn{
	{Name: "name", Type: "text"},
	{Name: "n", Type: "bigint"},
	{Name: "score", Type: "double precision"},
	{Name: "done", Type: "boolean"},
	{Name: "ref", Type: "uuid"},
	{Name: "at", Type: "timestamptz"},
	{Name: "tags", Type: "jsonb"},
	{Name: "opt", Type: "text"},
}

func sqtValues(state EntityState) []any {
	s := state.(*sqtState)
	return []any{s.Name, s.N, s.Score, s.Done, s.Ref, s.At, JSONValue(s.Tags), s.Opt}
}

// sqtTable is written the way the default (Postgres) generator target
// writes it: the SQLite runtime must not depend on a SQLite-targeted DDL.
func sqtTable(entity, name string, cols []TableColumn, indexes []TableIndex) *TableDef {
	var b strings.Builder
	b.WriteString("CREATE TABLE IF NOT EXISTS " + name + " (\n\tservice text NOT NULL,\n\tnamespace text NOT NULL,\n\tid uuid NOT NULL,\n")
	for _, c := range cols {
		b.WriteString("\t\"" + c.Name + "\" " + c.Type + ",\n")
	}
	b.WriteString("\tupdated_at timestamptz NOT NULL DEFAULT now(),\n\tPRIMARY KEY (service, namespace, id)\n);")
	return &TableDef{Entity: entity, Name: name, DDL: b.String(), Columns: cols, Values: sqtValues, Indexes: indexes}
}

func sqtRegistry(cols []TableColumn) *Registry {
	return &Registry{
		Service: "sqt",
		Aggregates: []*AggregateDef{{
			Name:     "Thing",
			NewState: func() AggregateState { return &sqtState{} },
			Commands: []*CommandDef{{
				Name:  "SetThing",
				New:   func() Command { return &sqtSetThing{} },
				Emits: []string{"Set"},
				Handle: func(_ context.Context, _ AggregateState, cmd Command) ([]any, error) {
					s := sqtSet(cmd.(*sqtSetThing).State)
					return []any{&s}, nil
				},
			}},
		}},
		Events: []*EventDef{{Name: "Set", SchemaVersion: 1, New: func() any { return &sqtSet{} }}},
		Projections: []*ProjectionDef{{
			Name:     "ThingViews",
			Events:   []string{"Set"},
			Entity:   "ThingView",
			NewState: func() EntityState { return &sqtState{} },
			EntityID: func(evt *Event) uuid.UUID { return evt.AggregateID },
		}},
		Tables: []*TableDef{
			sqtTable("Thing", "loom_t_sqt_thing", sqtColumns, nil),
			sqtTable("ThingView", "loom_t_sqt_thing_view", cols, []TableIndex{{
				Name: "idx_thing_view_n",
				DDL:  `CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_thing_view_n ON loom_t_sqt_thing_view ("service", "namespace", "n" DESC NULLS LAST, "id" DESC);`,
			}}),
		},
	}
}

func sqtClient(t *testing.T, path string, reg *Registry) *Client {
	t.Helper()
	c, err := New(Config{SQLitePath: path, Registry: reg, Generation: -1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.db.(*sqliteStorage).db.Close() })
	return c
}

// sqtCatchUp folds the whole log into every projection by hand.
func sqtCatchUp(t *testing.T, ctx context.Context, c *Client) {
	t.Helper()
	head, err := c.maxLogSeq(ctx)
	if err != nil {
		t.Fatal(err)
	}
	c.fan.setHead(head)
	c.leader.Store(true)
	for _, p := range c.reg.Projections {
		pos := c.track(newRunnerPos("projection:"+p.Name, nil))
		step := c.projectionStep(p, pos)
		for i := 0; ; i++ {
			if i > 100 {
				t.Fatal("never caught up")
			}
			n, err := step(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if n == 0 {
				break
			}
		}
	}
}

func TestSQLiteTypedTables(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "typed.db")
	c := sqtClient(t, path, sqtRegistry(sqtColumns))
	for i := 0; i < 2; i++ { // repeat migration is a no-op
		if err := c.Migrate(ctx); err != nil {
			t.Fatalf("Migrate #%d: %v", i+1, err)
		}
	}

	base := time.Date(2026, 3, 4, 5, 6, 7, 123456000, time.UTC)
	opt := "set"
	ids := make([]uuid.UUID, 6)
	want := map[uuid.UUID]sqtState{}
	for i := range ids {
		ids[i] = uuid.New()
		s := sqtState{
			Name:  []string{"Alpha", "beta", "Gamma", "delta", "Épsilon", "zeta"}[i],
			N:     int64(10 * (i % 3)),
			Score: float64(i) + 0.5,
			Done:  i%2 == 0,
			Ref:   uuid.New(),
			At:    base.Add(time.Duration(i) * time.Hour),
			Tags:  []string{"t", strings.Repeat("x", i)},
		}
		if i%3 == 0 {
			s.Opt = &opt
		}
		want[ids[i]] = s
		if err := c.Dispatch(ctx, &sqtSetThing{NS: "a", ID: ids[i], State: s}); err != nil {
			t.Fatal(err)
		}
	}
	other := uuid.New()
	if err := c.Dispatch(ctx, &sqtSetThing{NS: "b", ID: other, State: sqtState{Name: "other", At: base}}); err != nil {
		t.Fatal(err)
	}
	// an update to an existing row, folded in the same batch as its insert
	upd := want[ids[1]]
	upd.Name, upd.N, upd.Opt = "beta2", 99, &opt
	want[ids[1]] = upd
	if err := c.Dispatch(ctx, &sqtSetThing{NS: "a", ID: ids[1], State: upd}); err != nil {
		t.Fatal(err)
	}
	sqtCatchUp(t, ctx, c)

	if err := c.RebuildOnline(ctx, "ThingViews", &RebuildOnlineOptions{BatchSize: 2}); err != nil {
		t.Fatal(err)
	}
	batch, err := c.Entities(ctx, "ThingView", "a", append(append([]uuid.UUID{}, ids[:]...), other))
	if err != nil || len(batch) != len(want) {
		t.Fatalf("batch: %d: %v", len(batch), err)
	}
	check := func(entity string) {
		t.Helper()
		for id, w := range want {
			var got *sqtState
			if entity == "ThingView" {
				st, err := c.Entity(ctx, entity, "a", id)
				if err != nil || st == nil {
					t.Fatalf("Entity %s: %v %v", id, st, err)
				}
				got = st.(*sqtState)
				if !reflect.DeepEqual(batch[id], got) {
					t.Fatalf("batch differs for %v: %#v vs %#v", id, batch[id], got)
				}
			} else {
				rows, err := c.QueryEntities(ctx, entity, Query{Namespace: "a", Filters: []Filter{{Field: "ref", Value: w.Ref.String()}}})
				if err != nil || len(rows) != 1 {
					t.Fatalf("query %s by ref: %d rows, %v", entity, len(rows), err)
				}
				got = &sqtState{}
				if err := json.Unmarshal(rows[0].Data, got); err != nil {
					t.Fatal(err)
				}
			}
			gb, _ := json.Marshal(got)
			wb, _ := json.Marshal(w)
			if string(gb) != string(wb) {
				t.Fatalf("%s %s:\n got %s\nwant %s", entity, id, gb, wb)
			}
		}
	}
	check("ThingView")
	check("Thing") // the aggregate mirror, written by Dispatch
	if st, err := c.Entity(ctx, "ThingView", "a", uuid.New()); err != nil || st != nil {
		t.Fatalf("missing entity = %v, %v", st, err)
	}
	if st, err := c.Entity(ctx, "ThingView", "a", other); err != nil || st != nil {
		t.Fatalf("other namespace leaked: %v, %v", st, err)
	}

	names := func(q Query) []string {
		t.Helper()
		q.Namespace = "a"
		rows, err := c.QueryEntities(ctx, "ThingView", q)
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, r := range rows {
			var s sqtState
			if err := json.Unmarshal(r.Data, &s); err != nil {
				t.Fatal(err)
			}
			out = append(out, s.Name)
		}
		return out
	}
	eq := func(label string, got []string, want ...string) {
		t.Helper()
		if strings.Join(got, ",") != strings.Join(want, ",") {
			t.Fatalf("%s = %v, want %v", label, got, want)
		}
	}
	eq("n>=10 by score", names(Query{OrderBy: "score", Filters: []Filter{{Field: "n", Op: "gte", Value: "10"}}}), "beta2", "Gamma", "Épsilon", "zeta")
	eq("done", names(Query{OrderBy: "score", Filters: []Filter{{Field: "done", Value: "true"}}}), "Alpha", "Gamma", "Épsilon")
	eq("like", names(Query{OrderBy: "score", Filters: []Filter{{Field: "name", Op: "like", Value: "ÉPS"}}}), "Épsilon")
	eq("at>", names(Query{OrderBy: "-at", Filters: []Filter{{Field: "at", Op: "gt", Value: base.Add(3 * time.Hour).Format(time.RFC3339Nano)}}}), "zeta", "Épsilon")
	eq("score<", names(Query{OrderBy: "-score", Filters: []Filter{{Field: "score", Op: "lt", Value: "2"}}}), "beta2", "Alpha")
	if _, err := c.QueryEntities(ctx, "ThingView", Query{Namespace: "a", Filters: []Filter{{Field: "n", Value: "x"}}}); err == nil {
		t.Fatal("non-integer bigint filter accepted")
	}
	if _, err := c.QueryEntities(ctx, "ThingView", Query{Namespace: "a", Filters: []Filter{{Field: "tags", Value: "x"}}}); err == nil {
		t.Fatal("jsonb filter accepted")
	}
	all, err := c.QueryEntities(ctx, "ThingView", Query{AllNamespaces: true})
	if err != nil || len(all) != 7 {
		t.Fatalf("all namespaces: %d rows, %v", len(all), err)
	}

	// keyset pages over every order shape, nullable columns last
	for _, order := range []string{"", "updated_at", "-updated_at", "n", "-n", "opt", "-opt", "at", "-done", "ref", "score"} {
		full := names(Query{OrderBy: order, Limit: 100})
		var paged []string
		var after *Cursor
		for page := 0; page < 10; page++ {
			q := Query{Namespace: "a", OrderBy: order, Limit: 2, After: after}
			rows, err := c.QueryEntities(ctx, "ThingView", q)
			if err != nil {
				t.Fatalf("order %q: %v", order, err)
			}
			if len(rows) == 0 {
				break
			}
			for _, r := range rows {
				var s sqtState
				_ = json.Unmarshal(r.Data, &s)
				paged = append(paged, s.Name)
			}
			cur, err := rows[len(rows)-1].Cursor(order)
			if err != nil {
				t.Fatal(err)
			}
			after = &cur
		}
		eq("paged "+order, paged, full...)
		if len(full) != 6 {
			t.Fatalf("order %q: %d rows", order, len(full))
		}
		if order == "opt" || order == "-opt" {
			for _, name := range full[3:] { // Gamma, Épsilon, zeta have no opt
				if name != "Gamma" && name != "Épsilon" && name != "zeta" {
					t.Fatalf("order %q: nulls not last: %v", order, full)
				}
			}
		}
	}
	rows, err := c.QueryEntities(ctx, "ThingView", Query{Namespace: "a", Fields: []string{"name", "done", "id"}, OrderBy: "score", Limit: 1})
	if err != nil || len(rows) != 1 {
		t.Fatalf("fields: %v %v", rows, err)
	}
	if string(rows[0].Data) != `{"name":"Alpha","done":true}` {
		t.Fatalf("fields doc = %s", rows[0].Data)
	}

	var idx int
	if err := c.db.QueryRow(ctx, `SELECT count(*) FROM sqlite_master WHERE type='index' AND name='idx_thing_view_n'`).Scan(&idx); err != nil || idx != 1 {
		t.Fatalf("declared index: %d, %v", idx, err)
	}

	// additive DDL: a new column is added, existing rows keep their data
	_ = c.db.(*sqliteStorage).db.Close()
	grown := append(append([]TableColumn{}, sqtColumns...), TableColumn{Name: "extra", Type: "bigint"})
	reg := sqtRegistry(grown)
	reg.Tables[1].Values = func(state EntityState) []any { return append(sqtValues(state), int64(7)) }
	c = sqtClient(t, path, reg)
	if err := c.Migrate(ctx); err != nil {
		t.Fatalf("additive Migrate: %v", err)
	}
	live, err := c.liveColumns(ctx, "loom_t_sqt_thing_view")
	if err != nil || live["extra"] == "" {
		t.Fatalf("extra column not added: %v %v", live, err)
	}
	check("ThingView")

	// a type change is drift, refused
	_ = c.db.(*sqliteStorage).db.Close()
	drifted := append([]TableColumn{}, sqtColumns...)
	drifted[1] = TableColumn{Name: "n", Type: "text"}
	c = sqtClient(t, path, sqtRegistry(drifted))
	if err := c.Migrate(ctx); err == nil || !strings.Contains(err.Error(), "loom_t_sqt_thing_view.n") {
		t.Fatalf("drift Migrate = %v", err)
	}

	// a mirror created after the aggregate has history is backfilled
	_ = c.db.(*sqliteStorage).db.Close()
	c = sqtClient(t, path, reg)
	if _, err := c.db.Exec(ctx, `DROP TABLE loom_t_sqt_thing`); err != nil {
		t.Fatal(err)
	}
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	check("Thing")

	// Rebuild empties and refolds the projection table
	if _, err := c.db.Exec(ctx, `DELETE FROM loom_t_sqt_thing_view WHERE service='sqt'`); err != nil {
		t.Fatal(err)
	}
	if _, err := c.db.Exec(ctx, `DELETE FROM loom_checkpoints WHERE service='sqt'`); err != nil {
		t.Fatal(err)
	}
	sqtCatchUp(t, ctx, c)
	check("ThingView")
}

func TestSQLiteTableDoc(t *testing.T) {
	def := &TableDef{Name: "t", Columns: []TableColumn{{Name: "a", Type: "boolean"}, {Name: "b", Type: "jsonb"}}}
	got := sqliteTableDoc(def)
	for _, want := range []string{`'a'`, `"a"`, `json("b")`} {
		if !strings.Contains(got, want) {
			t.Fatalf("sqliteTableDoc = %s, missing %s", got, want)
		}
	}
	if strings.Contains(got, "t.") {
		t.Fatalf("sqliteTableDoc must not alias: %s", got)
	}

	// past json_object's chunk the document keeps every member, nulls too
	wide := &TableDef{Name: "loom_t_wide"}
	for i := range 120 {
		wide.Columns = append(wide.Columns, TableColumn{Name: fmt.Sprintf("c%d", i), Type: []string{"bigint", "boolean", "text"}[i%3]})
	}
	db, err := openSQLite(filepath.Join(t.TempDir(), "wide.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s := &sqliteStorage{db: db}
	ctx := context.Background()
	if _, err := s.Exec(ctx, sqliteTableDDL(wide)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Exec(ctx, `INSERT INTO loom_t_wide (service, namespace, id, c0, c1, c119) VALUES ('s', 'n', 'x', 5, 1, NULL)`); err != nil {
		t.Fatal(err)
	}
	var raw []byte
	if err := s.QueryRow(ctx, `SELECT `+sqliteTableDoc(wide)+` FROM loom_t_wide`).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	if len(doc) != 120 || doc["c0"] != float64(5) || doc["c1"] != true || doc["c119"] != nil {
		t.Fatalf("wide doc: %d members, c0=%v c1=%v c119=%v", len(doc), doc["c0"], doc["c1"], doc["c119"])
	}
	if _, ok := doc["c119"]; !ok {
		t.Fatal("null member dropped")
	}
}
