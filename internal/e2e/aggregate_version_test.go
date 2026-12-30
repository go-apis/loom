package e2e_test

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	loomgql "github.com/go-apis/loom/graphql"
	"github.com/go-apis/loom/internal/e2e"
)

// A Tally counts its own events, so its state says which version it is:
// a result whose version is not its n paired two different reads.
type tallyState struct {
	N int64 `json:"n"`
}

func (s *tallyState) Fold(string, any) error { s.N++; return nil }

type tallyBumped struct{}

func (*tallyBumped) LoomEvent() string { return "TallyBumped" }

type bumpTally struct{ loom.CommandBase }

func (*bumpTally) LoomCommand() string { return "BumpTally" }

// A Paper's state has a version of its own, which is not the stream's.
// Its time and object do not come back from a row byte for byte: a column
// holds microseconds, and jsonb orders keys its own way.
type paperState struct {
	Title   string          `json:"title"`
	Version string          `json:"version"`
	SavedAt time.Time       `json:"saved_at"`
	Meta    json.RawMessage `json:"meta"`
}

func (s *paperState) Fold(_ string, data any) error {
	if e, ok := data.(*paperSaved); ok && e.Title != "" {
		s.Title, s.Version = e.Title, e.Version
		s.SavedAt = time.Date(2026, 1, 2, 3, 4, 5, 123456789, time.UTC)
		s.Meta = json.RawMessage(`{"long": 1, "b": [true, null]}`)
	}
	return nil
}

type paperSaved struct {
	Title   string `json:"title"`
	Version string `json:"version"`
}

func (*paperSaved) LoomEvent() string { return "PaperSaved" }

type savePaper struct {
	loom.CommandBase
	Title   string `json:"title"`
	Version string `json:"version"`
}

func (*savePaper) LoomCommand() string { return "SavePaper" }

// versionTable is written as code generated before the version column was:
// neither its DDL nor its columns name it.
func versionTable(entity, name string, values func(loom.EntityState) []any, cols ...loom.TableColumn) *loom.TableDef {
	var b strings.Builder
	fmt.Fprintf(&b, "CREATE TABLE IF NOT EXISTS %s (\n\tservice text NOT NULL,\n\tnamespace text NOT NULL,\n\tid uuid NOT NULL,\n", name)
	for _, c := range cols {
		fmt.Fprintf(&b, "\t%q %s,\n", c.Name, c.Type)
	}
	b.WriteString("\tupdated_at timestamptz NOT NULL DEFAULT now(),\n\tPRIMARY KEY (service, namespace, id)\n);")
	return &loom.TableDef{Entity: entity, Name: name, DDL: b.String(), Columns: cols, Values: values}
}

func versionRegistry() *loom.Registry {
	return &loom.Registry{
		Service: "ver",
		Aggregates: []*loom.AggregateDef{{
			Name:          "Tally",
			NewState:      func() loom.AggregateState { return &tallyState{} },
			SnapshotEvery: 3,
			Commands: []*loom.CommandDef{{
				Name: "BumpTally", New: func() loom.Command { return &bumpTally{} }, Emits: []string{"TallyBumped"},
				Handle: func(context.Context, loom.AggregateState, loom.Command) ([]any, error) {
					return []any{&tallyBumped{}}, nil
				},
			}},
		}, {
			Name:     "Paper",
			NewState: func() loom.AggregateState { return &paperState{} },
			Commands: []*loom.CommandDef{{
				Name: "SavePaper", New: func() loom.Command { return &savePaper{} }, Emits: []string{"PaperSaved"},
				Handle: func(_ context.Context, _ loom.AggregateState, cmd loom.Command) ([]any, error) {
					c := cmd.(*savePaper)
					return []any{&paperSaved{Title: c.Title, Version: c.Version}}, nil
				},
			}},
		}},
		Events: []*loom.EventDef{
			{Name: "TallyBumped", SchemaVersion: 1, New: func() any { return &tallyBumped{} }},
			{Name: "PaperSaved", SchemaVersion: 1, New: func() any { return &paperSaved{} }},
		},
		Tables: []*loom.TableDef{
			versionTable("Tally", "loom_t_ver_tally",
				func(s loom.EntityState) []any { return []any{s.(*tallyState).N} },
				loom.TableColumn{Name: "n", Type: "bigint"}),
			versionTable("Paper", "loom_t_ver_paper",
				func(s loom.EntityState) []any {
					p := s.(*paperState)
					return []any{p.Title, p.Version, p.SavedAt, loom.JSONValue(p.Meta)}
				},
				loom.TableColumn{Name: "title", Type: "text"}, loom.TableColumn{Name: "version", Type: "text"},
				loom.TableColumn{Name: "saved_at", Type: "timestamptz"}, loom.TableColumn{Name: "meta", Type: "jsonb"}),
		},
	}
}

type versionFixture struct {
	ctx  context.Context
	cli  *loom.Client
	exec func(t *testing.T, sql string)
	// stored is a tally row's n and version, as the table holds them.
	stored   func(t *testing.T, id uuid.UUID) (n int64, version sql.NullInt64)
	texts    func(t *testing.T, sql string) []string
	postgres bool
	url      string
}

func newVersionFixture(t *testing.T, store e2e.ResourceStore) *versionFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	cli, err := loom.New(loom.Config{DB: store.DB, SQLitePath: store.SQLitePath, Registry: versionRegistry()})
	if err != nil {
		t.Fatal(err)
	}
	f := &versionFixture{ctx: ctx, cli: cli, postgres: store.Postgres()}
	const read = `SELECT n, loom_version FROM loom_t_ver_tally WHERE id=$1`
	if store.Postgres() {
		f.exec = func(t *testing.T, q string) {
			t.Helper()
			if _, err := store.DB.Exec(ctx, q); err != nil {
				t.Fatalf("%s: %v", q, err)
			}
		}
		f.stored = func(t *testing.T, id uuid.UUID) (n int64, v sql.NullInt64) {
			t.Helper()
			if err := store.DB.QueryRow(ctx, read, id).Scan(&n, &v); err != nil {
				t.Fatal(err)
			}
			return n, v
		}
		f.texts = func(t *testing.T, q string) []string {
			t.Helper()
			rows, err := store.DB.Query(ctx, q)
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			out, err := scanTexts(rows)
			if err != nil {
				t.Fatal(err)
			}
			return out
		}
	} else {
		db, err := sql.Open("sqlite", store.SQLitePath+"?_pragma=busy_timeout(30000)")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		f.exec = func(t *testing.T, q string) {
			t.Helper()
			if _, err := db.ExecContext(ctx, q); err != nil {
				t.Fatalf("%s: %v", q, err)
			}
		}
		f.stored = func(t *testing.T, id uuid.UUID) (n int64, v sql.NullInt64) {
			t.Helper()
			if err := db.QueryRowContext(ctx, read, id.String()).Scan(&n, &v); err != nil {
				t.Fatal(err)
			}
			return n, v
		}
		f.texts = func(t *testing.T, q string) []string {
			t.Helper()
			rows, err := db.QueryContext(ctx, q)
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			out, err := scanTexts(rows)
			if err != nil {
				t.Fatal(err)
			}
			return out
		}
	}
	f.migrate(t)
	if err := cli.Start(ctx, 20*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	gateway, err := loomgql.New(loomgql.Config{Services: []*loom.Client{cli}})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(gateway)
	t.Cleanup(srv.Close)
	t.Cleanup(cancel) // ends the subscriptions before the server waits for them
	f.url = srv.URL
	return f
}

func scanTexts(rows interface {
	Next() bool
	Scan(...any) error
	Err() error
}) (out []string, _ error) {
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

func (f *versionFixture) migrate(t *testing.T) {
	t.Helper()
	if err := f.cli.Migrate(f.ctx); err != nil {
		t.Fatal(err)
	}
}

func (f *versionFixture) bump(id uuid.UUID, times int) error {
	for range times {
		if err := f.cli.Dispatch(f.ctx, &bumpTally{loom.CommandBase{AggregateID: id, Namespace: "default"}}); err != nil {
			return err
		}
	}
	return nil
}

func (f *versionFixture) save(t *testing.T, id uuid.UUID, title, version string) {
	t.Helper()
	if err := f.cli.Dispatch(f.ctx, &savePaper{loom.CommandBase{AggregateID: id, Namespace: "default"}, title, version}); err != nil {
		t.Fatal(err)
	}
}

func (f *versionFixture) query(t *testing.T, q string) map[string]any {
	t.Helper()
	body, _ := json.Marshal(map[string]any{"query": q})
	resp, err := http.Post(f.url, "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	return versionResult(t, resp.Body)
}

func versionResult(t *testing.T, body io.Reader) map[string]any {
	t.Helper()
	var out struct {
		Data   map[string]any `json:"data"`
		Errors []any          `json:"errors"`
	}
	if err := json.NewDecoder(body).Decode(&out); err != nil || len(out.Errors) > 0 {
		t.Fatalf("gateway: %+v (%v)", out.Errors, err)
	}
	return out.Data
}

// subscribe opens a subscription and returns its next payload's root field.
func (f *versionFixture) subscribe(t *testing.T, q string) func() any {
	t.Helper()
	req, err := http.NewRequestWithContext(f.ctx, http.MethodGet, f.url+"?query="+url.QueryEscape(q), nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Accept", "text/event-stream")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	scanner := bufio.NewScanner(resp.Body)
	return func() any {
		t.Helper()
		event, data := readSSE(t, scanner)
		if event != "next" {
			t.Fatalf("want next, got %q: %s", event, data)
		}
		for _, v := range versionResult(t, strings.NewReader(data)) {
			return v
		}
		return nil
	}
}

// exact fails unless every tally of a result carries the version its n was
// folded to, and returns the highest.
func exact(t *testing.T, from string, result any) (top float64) {
	t.Helper()
	list, isList := result.([]any)
	if !isList {
		list = []any{result}
	}
	for _, r := range list {
		doc, _ := r.(map[string]any)
		n, ok := doc["n"].(float64)
		if !ok || doc["version"] != n {
			t.Fatalf("%s: n %v at version %v", from, doc["n"], doc["version"])
		}
		top = max(top, n)
	}
	return top
}

// Every aggregate the gateway returns carries the version of exactly the
// state beside it — single, list and subscription, also while the aggregate
// is written — and so does every mirror row, new or from before the column.
func TestProductGapG48(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		f := newVersionFixture(t, store)
		t.Run("concurrent update", f.concurrentUpdate)
		t.Run("selections", f.selections)
		t.Run("state with a version", f.ownVersion)
		t.Run("names taken by joins", f.joinNames)
		t.Run("older writer", f.olderWriter)
		t.Run("rows from before", f.backfill)
		t.Run("backfill beside writers", f.backfillBesideWriters)
	})
}

func (f *versionFixture) concurrentUpdate(t *testing.T) {
	const writes = 60
	id, other := uuid.New(), uuid.New()
	for _, each := range []uuid.UUID{id, other} {
		if err := f.bump(each, 1); err != nil {
			t.Fatal(err)
		}
	}
	single := fmt.Sprintf(`tally(namespace: "default", id: %q) { n version }`, id)
	const list = `tallys(namespace: "default") { n version }`
	followOne := f.subscribe(t, fmt.Sprintf(`subscription { tallyChanged(namespace: "default", id: %q) { n version } }`, id))
	followAll := f.subscribe(t, `subscription { tallysChanged(namespace: "default") { n version } }`)

	done := make(chan error, 2)
	for _, each := range []uuid.UUID{id, other} {
		go func() { done <- f.bump(each, writes-1) }()
	}
	for running := 2; running > 0; {
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
			running--
		default:
		}
		got := f.query(t, "{ "+single+" "+list+" }")
		exact(t, "single", got["tally"])
		exact(t, "list", got["tallys"])
		rows, err := f.cli.QueryEntities(f.ctx, "Tally", loom.Query{Namespace: "default"})
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range rows {
			if strings.ReplaceAll(string(r.Data), " ", "") != fmt.Sprintf(`{"n":%d}`, r.Version) {
				t.Fatalf("row %s at version %d", r.Data, r.Version)
			}
		}
	}
	for exact(t, "single subscription", followOne()) < writes {
	}
	for exact(t, "list subscription", followAll()) < writes {
	}
	for _, each := range []uuid.UUID{id, other} {
		if n, v := f.stored(t, each); n != writes || v.Int64 != writes {
			t.Fatalf("stored n %d at version %+v, want %d", n, v, writes)
		}
	}
}

// A version asked for with less than the whole state is still the row's.
func (f *versionFixture) selections(t *testing.T) {
	id := uuid.New()
	if err := f.bump(id, 3); err != nil {
		t.Fatal(err)
	}
	where := fmt.Sprintf(`namespace: "default", where: [{field: "n", op: EQ, value: "3"}]`)
	got := f.query(t, fmt.Sprintf(`{
		bare: tallys(%[1]s) { id version }
		spread: tallys(%[1]s) { ...on Tally { at: version n } }
		one: tally(namespace: "default", id: %[2]q) { version }
	}`, where, id))
	bare := got["bare"].([]any)[0].(map[string]any)
	spread := got["spread"].([]any)[0].(map[string]any)
	if bare["id"] != id.String() || bare["version"] != 3.0 || spread["at"] != 3.0 || spread["n"] != 3.0 || got["one"].(map[string]any)["version"] != 3.0 {
		t.Fatalf("got %v", got)
	}
}

// The stream's version never takes the place of a state field.
func (f *versionFixture) ownVersion(t *testing.T) {
	id := uuid.New()
	f.save(t, id, "one", "draft")
	fields := `{ title version aggregateVersion }`
	changed := f.subscribe(t, fmt.Sprintf(`subscription { paperChanged(namespace: "default", id: %q) %s }`, id, fields))
	plain := f.subscribe(t, fmt.Sprintf(`subscription { paperChanged(namespace: "default", id: %q) { title } }`, id))
	want := func(from string, got any, title, version string, stream float64) {
		t.Helper()
		doc, _ := got.(map[string]any)
		if doc["title"] != title || doc["version"] != version || doc["aggregateVersion"] != stream {
			t.Fatalf("%s: %v, want %s %s at %v", from, got, title, version, stream)
		}
	}
	want("subscription", changed(), "one", "draft", 1)
	if got := plain().(map[string]any); got["title"] != "one" {
		t.Fatalf("plain: %v", got)
	}

	f.save(t, id, "", "") // an event that leaves the state as it was
	want("subscription", changed(), "one", "draft", 2)
	got := f.query(t, fmt.Sprintf(`{ paper(namespace: "default", id: %q) %[2]s papers(namespace: "default") %[2]s }`, id, fields))
	want("single", got["paper"], "one", "draft", 2)
	want("list", got["papers"].([]any)[0], "one", "draft", 2)

	f.save(t, id, "two", "final")
	want("subscription", changed(), "two", "final", 3)
	// who did not ask for the version was not sent the same doc again
	if got := plain().(map[string]any); got["title"] != "two" {
		t.Fatalf("plain: %v", got)
	}
	groups, err := f.cli.QueryEntityGroups(f.ctx, "Paper", "title", []string{"two"}, loom.Query{Namespace: "default"})
	if err != nil || len(groups["two"]) != 1 || groups["two"][0].Version != 3 || strings.Contains(string(groups["two"][0].Data), "loom_version") {
		t.Fatalf("groups %+v (%v)", groups, err)
	}
}

// A join named like the version field keeps its name, and the version is
// still served, under the next one.
func (f *versionFixture) joinNames(t *testing.T) {
	tally, paper := uuid.New(), uuid.New()
	if err := f.bump(tally, 2); err != nil {
		t.Fatal(err)
	}
	f.save(t, paper, "joined", "draft")
	join := func(on, field string) loomgql.Join {
		return loomgql.Join{OnType: on, Field: field, Returns: "Tally",
			Resolve: func(context.Context, map[string]any) (any, error) { return map[string]any{"n": 42}, nil }}
	}
	gateway, err := loomgql.New(loomgql.Config{Services: []*loom.Client{f.cli}, Joins: []loomgql.Join{
		join("Tally", "version"), join("Paper", "aggregateVersion"), join("Paper", "aggregateVersion2"),
	}})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(gateway)
	t.Cleanup(srv.Close)
	joined := *f
	joined.url = srv.URL

	const tallyFields = `{ id version { n } aggregateVersion }`
	const paperFields = `{ id version aggregateVersion { n } aggregateVersion2 { n } aggregateVersion3 }`
	got := joined.query(t, fmt.Sprintf(`{
		tally(namespace: "default", id: %[1]q) %[3]s tallys(namespace: "default") %[3]s
		paper(namespace: "default", id: %[2]q) %[4]s papers(namespace: "default") %[4]s
	}`, tally, paper, tallyFields, paperFields))
	ctx, cancel := context.WithCancel(f.ctx)
	defer cancel() // ends the subscriptions before the server waits for them
	joined.ctx = ctx
	got["tallyChanged"] = joined.subscribe(t, fmt.Sprintf(`subscription { tallyChanged(namespace: "default", id: %q) %s }`, tally, tallyFields))()
	got["papersChanged"] = joined.subscribe(t, `subscription { papersChanged(namespace: "default") `+paperFields+` }`)()

	other := map[string]any{"n": 42.0}
	want := map[string]map[string]any{
		tally.String(): {"id": tally.String(), "version": other, "aggregateVersion": 2.0},
		paper.String(): {"id": paper.String(), "version": "draft", "aggregateVersion": other, "aggregateVersion2": other, "aggregateVersion3": 1.0},
	}
	for from, result := range got {
		list, isList := result.([]any)
		if !isList {
			list = []any{result}
		}
		found := false
		for _, r := range list {
			doc := r.(map[string]any)
			if w := want[doc["id"].(string)]; w != nil {
				found = true
				if !reflect.DeepEqual(doc, w) {
					t.Fatalf("%s: %v, want %v", from, doc, w)
				}
			}
		}
		if !found {
			t.Fatalf("%s: %v", from, result)
		}
	}
}

// An instance of the last release writes the state and no version, during a
// rollout or after a rollback.
func (f *versionFixture) olderWriter(t *testing.T) {
	id := uuid.New()
	if err := f.bump(id, 4); err != nil {
		t.Fatal(err)
	}
	upsert := fmt.Sprintf(`INSERT INTO loom_t_ver_tally (service, namespace, id, "n", updated_at) VALUES ('ver', 'default', '%s', 4, now())
		ON CONFLICT (service, namespace, id) DO UPDATE SET "n" = EXCLUDED."n", updated_at = now()`, id)
	for name, before := range map[string]string{
		"updated":     fmt.Sprintf(`UPDATE loom_t_ver_tally SET n=3, loom_version=3 WHERE id='%s'`, id),
		"unversioned": fmt.Sprintf(`UPDATE loom_t_ver_tally SET n=3, loom_version=NULL WHERE id='%s'`, id),
		"inserted":    fmt.Sprintf(`DELETE FROM loom_t_ver_tally WHERE id='%s'`, id),
	} {
		f.exec(t, before)
		f.exec(t, upsert)
		if n, v := f.stored(t, id); n != 4 || v.Int64 != 4 {
			t.Fatalf("%s: n %d at version %+v, want 4", name, n, v)
		}
	}
}

// unmigrate puts the mirror back as the last release left it.
func (f *versionFixture) unmigrate(t *testing.T) {
	t.Helper()
	if f.postgres {
		f.exec(t, `DROP TRIGGER loom_version_insert ON loom_t_ver_tally; DROP TRIGGER loom_version_update ON loom_t_ver_tally`)
	} else {
		f.exec(t, `DROP TRIGGER loom_t_ver_tally_version_insert; DROP TRIGGER loom_t_ver_tally_version_update`)
	}
	f.exec(t, `ALTER TABLE loom_t_ver_tally DROP COLUMN loom_version`)
}

// A row from before the column gets the version of the state it holds, also
// when that is not the stream's head.
func (f *versionFixture) backfill(t *testing.T) {
	current, stale, changed, ghost, quiet := uuid.New(), uuid.New(), uuid.New(), uuid.New(), uuid.New()
	for id, n := range map[uuid.UUID]int{current: 7, stale: 5, changed: 5} {
		if err := f.bump(id, n); err != nil {
			t.Fatal(err)
		}
	}
	f.save(t, quiet, "quiet", "draft")
	f.save(t, quiet, "", "") // versions 1 and 2 fold to the same state
	f.save(t, quiet, "later", "final")
	f.unmigrate(t)
	// stale stopped at its version 2, before the snapshot at 3; changed holds
	// what no version folds to, as when the fold is not what it was
	f.exec(t, fmt.Sprintf(`UPDATE loom_t_ver_tally SET n=2 WHERE id='%s'`, stale))
	f.exec(t, fmt.Sprintf(`UPDATE loom_t_ver_tally SET n=99 WHERE id='%s'`, changed))
	f.exec(t, fmt.Sprintf(`UPDATE loom_t_ver_paper SET title='quiet', version='draft', loom_version=NULL WHERE id='%s'`, quiet))

	plan, err := f.cli.MigrationPlan(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(plan.Changes, func(c loom.MigrationChange) bool {
		return c.Object == "loom_t_ver_tally.loom_version" && c.Action == "add_column"
	}) {
		t.Fatalf("plan does not add the column: %+v", plan)
	}
	const updated = `SELECT CAST(id AS text) || ' ' || CAST(updated_at AS text) FROM loom_t_ver_tally ORDER BY id`
	before := f.texts(t, updated)
	want := map[uuid.UUID][2]int64{current: {7, 7}, stale: {2, 2}, changed: {5, 5}}
	check := func() {
		t.Helper()
		for id, want := range want {
			if n, v := f.stored(t, id); n != want[0] || v.Int64 != want[1] {
				t.Fatalf("backfilled n %d at version %+v, want %v", n, v, want)
			}
		}
		got := f.texts(t, fmt.Sprintf(`SELECT title || ' ' || CAST(loom_version AS text) FROM loom_t_ver_paper WHERE id='%s'`, quiet))
		if !slices.Equal(got, []string{"quiet 2"}) {
			t.Fatalf("paper and version %v, want quiet 2", got)
		}
	}
	for range 2 { // repeating it changes nothing
		f.migrate(t)
		check()
	}
	if after := f.texts(t, updated); !slices.Equal(after, before) {
		t.Fatalf("backfill moved updated_at from %v to %v", before, after)
	}
	if plan, err := f.cli.MigrationPlan(f.ctx); err != nil || plan.Status != "current" {
		t.Fatalf("after Migrate: %+v (%v)", plan, err)
	}
	exact(t, "list", f.query(t, `{ tallys(namespace: "default") { n version } }`)["tallys"])

	// a row with no stream is no version of anything: Migrate says so, after
	// it has stamped the others, and gives it none
	f.exec(t, `UPDATE loom_t_ver_tally SET loom_version=NULL`)
	f.exec(t, fmt.Sprintf(`INSERT INTO loom_t_ver_tally (service, namespace, id, n, updated_at) VALUES ('ver', 'a-ghost', '%s', 9, now())`, ghost))
	if err := f.cli.Migrate(f.ctx); err == nil || !strings.Contains(err.Error(), "loom_t_ver_tally a-ghost/"+ghost.String()) {
		t.Fatalf("Migrate over a row with no events: %v", err)
	}
	check()
	if n, v := f.stored(t, ghost); n != 9 || v.Valid {
		t.Fatalf("row with no events: n %d at version %+v, want 9 at none", n, v)
	}
	rows, err := f.cli.QueryEntities(f.ctx, "Tally", loom.Query{Namespace: "a-ghost"})
	if err != nil || len(rows) != 1 || rows[0].Version != 0 {
		t.Fatalf("read of a row with no version: %+v (%v)", rows, err)
	}
	f.exec(t, fmt.Sprintf(`DELETE FROM loom_t_ver_tally WHERE id='%s'`, ghost))
	f.migrate(t)
}

// Migrate stamps old rows, over more than one page of them, while commands
// write some of the same aggregates.
func (f *versionFixture) backfillBesideWriters(t *testing.T) {
	const writers, writes = 4, 25
	ids := make([]uuid.UUID, writers)
	for i := range ids {
		ids[i] = uuid.New()
		if err := f.bump(ids[i], 1); err != nil {
			t.Fatal(err)
		}
	}
	// streams of one event, and their rows
	var events, rows strings.Builder
	for i := range 600 {
		if i > 0 {
			events.WriteString(", ")
			rows.WriteString(", ")
		}
		id := uuid.New()
		fmt.Fprintf(&events, "('ver', 'a-page', 'Tally', '%s', 1, 'TallyBumped', '{}')", id)
		fmt.Fprintf(&rows, "('ver', 'a-page', '%s', 1, now())", id)
	}
	f.exec(t, "INSERT INTO loom_events (service, namespace, aggregate_type, aggregate_id, version, type, data) VALUES "+events.String())
	f.exec(t, "INSERT INTO loom_t_ver_tally (service, namespace, id, n, updated_at) VALUES "+rows.String())
	f.exec(t, `UPDATE loom_t_ver_tally SET loom_version=NULL`)

	// the writers start once the first page is being stamped: their own rows
	// sort after it
	done := make(chan error, writers+1)
	go func() { done <- f.cli.Migrate(f.ctx) }()
	for len(f.texts(t, `SELECT CAST(id AS text) FROM loom_t_ver_tally WHERE loom_version IS NOT NULL LIMIT 1`)) == 0 {
		select {
		case err := <-done:
			t.Fatalf("Migrate stamped no row: %v", err)
		default:
		}
	}
	for _, id := range ids {
		go func() { done <- f.bump(id, writes-1) }()
	}
	for range writers + 1 {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range ids {
		if n, v := f.stored(t, id); n != writes || v.Int64 != writes {
			t.Fatalf("n %d at version %+v, want %d", n, v, writes)
		}
	}
	if left := f.texts(t, `SELECT CAST(id AS text) FROM loom_t_ver_tally WHERE loom_version IS NULL OR loom_version <> n`); len(left) > 0 {
		t.Fatalf("%d rows not at the version of their state", len(left))
	}

	// a mirror made anew, as when @table is added to an aggregate with history
	f.exec(t, `DROP TABLE loom_t_ver_tally`)
	f.migrate(t)
	for _, id := range ids {
		if n, v := f.stored(t, id); n != writes || v.Int64 != writes {
			t.Fatalf("new mirror: n %d at version %+v, want %d", n, v, writes)
		}
	}
}
