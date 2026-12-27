package e2e_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/e2e/replayfixture"
	"github.com/go-apis/loom/loomtest"
)

func on(cfg loom.Config, s e2e.ResourceStore) loom.Config {
	cfg.DB, cfg.SQLitePath = s.DB, s.SQLitePath
	return cfg
}

func replayClient(t *testing.T, s e2e.ResourceStore, o *replayfixture.Outside) *loom.Client {
	t.Helper()
	cfg, err := o.Config()
	if err != nil {
		t.Fatal(err)
	}
	c, err := loom.New(on(cfg, s))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := c.Close(context.Background()); err != nil {
			t.Errorf("closing a client: %v", err)
		}
	})
	return c
}

// playLive runs the scenario of the committed fixtures on this build, in real
// time, and answers a client on its store.
func playLive(t *testing.T, s e2e.ResourceStore) *loom.Client {
	t.Helper()
	o := replayfixture.NewOutside(time.Now())
	c := replayClient(t, s, o)
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	loomtest.TrustFreshResourceStore(t, c, replayfixture.Installation, "")
	var next *loom.Client
	if err := replayfixture.Play(t.Context(), t.Context(), c, func() (*loom.Client, error) {
		next = replayClient(t, s, o)
		return next, c.Close(t.Context())
	}); err != nil {
		t.Fatal(err)
	}
	return next
}

// rawStore reads tables as the engine holds them, by none of the code that
// captures and loads.
type rawStore struct {
	pg     *pgxpool.Pool
	sqlite *sql.DB
}

func openRaw(t *testing.T, s e2e.ResourceStore) rawStore {
	t.Helper()
	if s.DB != nil {
		return rawStore{pg: s.DB}
	}
	db, err := sql.Open("sqlite", "file:"+s.SQLitePath+"?_busy_timeout=5000")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return rawStore{sqlite: db}
}

func (r rawStore) strings(t *testing.T, query string, args ...any) []string {
	t.Helper()
	var out []string
	if r.pg != nil {
		rows, err := r.pg.Query(t.Context(), query, args...)
		if err != nil {
			t.Fatalf("%s: %v", query, err)
		}
		defer rows.Close()
		for rows.Next() {
			var s string
			if err := rows.Scan(&s); err != nil {
				t.Fatal(err)
			}
			out = append(out, s)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("%s: %v", query, err)
		}
		return out
	}
	rows, err := r.sqlite.QueryContext(t.Context(), query, args...)
	if err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	defer rows.Close()
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			t.Fatal(err)
		}
		out = append(out, s)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func (r rawStore) tables(t *testing.T) []string {
	t.Helper()
	if r.pg != nil {
		return r.strings(t, `SELECT relname::text FROM pg_class WHERE relkind IN ('r', 'p') AND relnamespace='public'::regnamespace ORDER BY 1`)
	}
	return r.strings(t, `SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY 1`)
}

func (r rawStore) columns(t *testing.T, table string) []string {
	t.Helper()
	if r.pg != nil {
		return r.strings(t, `SELECT column_name::text FROM information_schema.columns WHERE table_schema='public' AND table_name=$1 ORDER BY 1`, table)
	}
	return r.strings(t, `SELECT name FROM pragma_table_info(?) ORDER BY 1`, table)
}

// rows is every row of a table without the columns left out, each as one
// string that tells the type of every value, sorted.
func (r rawStore) rows(t *testing.T, table string, without ...string) []string {
	t.Helper()
	var parts []string
	for _, col := range r.columns(t, table) {
		if slices.Contains(without, col) {
			continue
		}
		if r.pg != nil {
			parts = append(parts, fmt.Sprintf(`'%s=' || coalesce(pg_typeof("%s")::text || ':' || "%s"::text, 'null')`, col, col, col))
		} else {
			parts = append(parts, fmt.Sprintf(`'%s=' || typeof("%s") || ':' || coalesce(quote("%s"), '')`, col, col, col))
		}
	}
	return r.strings(t, `SELECT `+strings.Join(parts, ` || ' | ' || `)+` FROM `+table+` ORDER BY 1`)
}

// of keeps the rows of the captured instances. A row that mentions the
// bystander belongs to it.
func of(rows []string) []string {
	hexed := strings.ToUpper(hex.EncodeToString([]byte(replayfixture.Bystander.ID.String()))) // SQLite quotes a blob
	return slices.DeleteFunc(rows, func(row string) bool {
		return strings.Contains(row, replayfixture.Bystander.ID.String()) || strings.Contains(row, hexed)
	})
}

func captured(t *testing.T, c *loom.Client, at time.Time) *loom.InstanceFixture {
	t.Helper()
	in := replayfixture.Release
	f, err := c.CaptureFixture(t.Context(), loom.CaptureOptions{Aggregate: in.Aggregate, Namespace: in.Namespace, ID: in.ID, At: at})
	if err != nil {
		t.Fatal(err)
	}
	return f
}

// throughFile is the fixture after a trip through its file format.
func throughFile(t *testing.T, f *loom.InstanceFixture) *loom.InstanceFixture {
	t.Helper()
	raw, err := json.MarshalIndent(f, "", " ")
	if err != nil {
		t.Fatal(err)
	}
	var out loom.InstanceFixture
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatal(err)
	}
	return &out
}

// required are the tables that the scenario must have rows in: with none, the
// comparison would prove nothing of them.
var required = []string{
	"loom_events", "loom_snapshots", "loom_loop_due", "loom_workflow_inbox", "loom_approvals", "loom_agents",
	"loom_operation_plans", "loom_operation_runs", "loom_operation_repairs", "loom_operation_interventions", "loom_operation_history",
	"loom_resource_bindings", "loom_resources", "loom_resource_instances", "loom_resource_owners",
	"loom_effects", "loom_timers", "loom_plans", "loom_batches", "loom_batch_items", "loom_dead_letters", "loom_outbox",
	"loom_keys", "loom_checkpoints", "loom_settings",
}

// planted are rows of the tables that the scenario does not reach, each for
// the release and one for the bystander if the table is of instances.
func plant(t *testing.T, r rawStore) (tables []string) {
	t.Helper()
	exec := func(query string) {
		t.Helper()
		var err error
		if r.pg != nil {
			_, err = r.pg.Exec(t.Context(), query)
		} else {
			_, err = r.sqlite.ExecContext(t.Context(), query)
		}
		if err != nil {
			t.Fatalf("%s: %v", query, err)
		}
	}
	at, policy := `'2026-03-02 10:00:00.123456+00'`, `'\x7b7d'`
	if r.pg == nil {
		at, policy = `1772445600123456`, `X'7B7D'`
	}
	installation, incarnation := replayfixture.Installation.String(), "5f0e8a34-6c1b-4a55-9d2b-0d6b2f6f1aff"
	for i, in := range []loom.ChildRef{replayfixture.Release, replayfixture.Bystander} {
		owner := fmt.Sprintf(`'%s', '%s', '%s', '%s'`, replayfixture.Service, in.Aggregate, in.Namespace, in.ID)
		outside := fmt.Sprintf("old-%d-%s", i, in.ID)
		exec(`INSERT INTO loom_resource_endings (installation, service, aggregate_type, namespace, aggregate_id, generation, started_at, deadline, completed_at)
			VALUES ('` + installation + `', ` + owner + `, 1, ` + at + `, ` + at + `, ` + at + `)`)
		exec(`INSERT INTO loom_resource_archive (installation, incarnation, service, aggregate_type, namespace, aggregate_id, name, attempt, seq, driver, outside,
			owner_digest, spec_digest, status, error, start_tries, stop_tries, claim_epoch, barrier_generation, notes, opened_at, archived_at)
			VALUES ('` + installation + `', '` + incarnation + `', ` + owner + `, 'old', 1, 1, 'fake', '` + outside + `', 'o', 's', 'released', '', 1, 1, 2, 0, '[]', ` + at + `, ` + at + `)`)
		exec(`INSERT INTO loom_resource_cleanups (installation, service, driver, outside, backend_id, purpose, claim_epoch, claimed_by, updated_at)
			VALUES ('` + installation + `', '` + replayfixture.Service + `', 'fake', '` + outside + `', 'b', 'orphan', 1, 'w', ` + at + `)`)
		exec(`INSERT INTO loom_resource_audit (service, installation, action, outcome, actor, reason, aggregate_type, namespace, aggregate_id, at)
			VALUES ('` + replayfixture.Service + `', '` + installation + `', 'resolve', 'done', 'operator', 'checked', '` + in.Aggregate + `', '` + in.Namespace + `', '` + in.ID.String() + `', ` + at + `)`)
		exec(fmt.Sprintf(`INSERT INTO loom_dismissed_letters (service, id, runner, envelope, error, attempts, redrives, parked_at, retry_key, handled, actor, reason)
			VALUES ('%s', %d, 'process:charging', '{"service":"replay","namespace":"%s","aggregate_type":"%s","aggregate_id":"%s","global_seq":1}', 'e', 3, 0, %s, 'k', true, 'operator', 'known')`,
			replayfixture.Service, 900+i, in.Namespace, in.Aggregate, in.ID, at))
		exec(`INSERT INTO loom_operation_migrations (service, aggregate_type, namespace, aggregate_id, operation_id, revision, from_revision, to_revision, from_digest, to_digest, policy, actor, reason, release, at)
			VALUES (` + owner + `, 'B', 9, '1', '2', 'd1', 'd2', ` + policy + `, 'operator', 'format 2', 412, ` + at + `)`)
		exec(`INSERT INTO loom_workflow_audit (service, action, outcome, aggregate_type, namespace, aggregate_id, from_version, to_version, actor, reason, release, generation, open_before, at)
			VALUES ('` + replayfixture.Service + `', 'migrate', 'done', '` + in.Aggregate + `', '` + in.Namespace + `', '` + in.ID.String() + `', 1, 2, 'operator', 'format 2', 412, 7, '{}', ` + at + `)`)
		// the event is named, and not its instance: event_key is that of loom_dedup
		exec(fmt.Sprintf(`INSERT INTO loom_delivery_versions (service, process, event_key, version, began_at)
			SELECT '%[1]s', 'charging-%[2]d', '%[1]s:' || min(global_seq), 2, %[3]s FROM loom_events WHERE aggregate_id='%[4]s'`,
			replayfixture.Service, i, at, in.ID))
		// a key it shares with the stream it was forked from
		exec(fmt.Sprintf(`INSERT INTO loom_key_aliases (service, namespace, stream_id, of_namespace) VALUES ('%s', '%s', '%s', 'south')`, replayfixture.Service, in.Namespace, in.ID))
	}
	return []string{"loom_resource_endings", "loom_resource_archive", "loom_resource_cleanups", "loom_resource_audit", "loom_dismissed_letters", "loom_key_aliases",
		"loom_operation_migrations", "loom_workflow_audit", "loom_delivery_versions"}
}

// left is what of a table a fixture leaves out: the whole of it, or a column.
func left(table string) (whole bool, columns []string) {
	for _, o := range loom.FixtureOmissions() {
		if o.Table == table && o.Column != "" {
			columns = append(columns, o.Column)
		}
		whole = whole || o.Table == table && o.Column == ""
	}
	return whole, columns
}

// partly are the tables that FixtureOmissions names for some of their rows.
var partly = map[string]func(string) bool{
	"loom_checkpoints":       func(row string) bool { return !strings.Contains(row, "projection:") },
	"loom_effects":           func(string) bool { return true },                                    // all are of the release's events
	"loom_delivery_versions": func(row string) bool { return strings.Contains(row, "charging-0") }, // not of the bystander
	"loom_batch_items":       func(string) bool { return true },                                    // the bystander's are gone already
	"loom_resource_audit":    func(row string) bool { return !strings.Contains(row, "aggregate_id=null") },
}

func TestReplayFixtureRoundTrip(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		source := playLive(t, store)
		raw := openRaw(t, store)
		must := append(plant(t, raw), required...)
		f := captured(t, source, time.Time{})

		emptied := store.Another(t)
		into := replayClient(t, emptied, replayfixture.NewOutside(time.Now()))
		if err := into.Migrate(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := into.LoadFixture(t.Context(), throughFile(t, f)); err != nil {
			t.Fatal(err)
		}
		loaded := openRaw(t, emptied)

		// every table that Loom has, whether the capture knows it or not
		for _, table := range raw.tables(t) {
			whole, columns := left(table)
			keep, some := partly[table]
			_, names := f.Tables[table]
			if whole && !some {
				if names {
					t.Errorf("%s is captured, and named as left out", table)
				}
				continue
			}
			want, got := of(raw.rows(t, table, columns...)), loaded.rows(t, table, columns...)
			if some {
				want = slices.DeleteFunc(want, func(row string) bool { return !keep(row) })
			}
			if slices.Contains(must, table) && len(want) == 0 {
				t.Errorf("the scenario left no row in %s", table)
			}
			if !slices.Equal(want, got) {
				t.Errorf("%s: %d rows, then %d\nwas\n  %s\nis\n  %s", table, len(want), len(got), strings.Join(want, "\n  "), strings.Join(got, "\n  "))
			}
		}

		// and the fixture of the loaded store is the fixture
		if again := captured(t, into, f.At); !reflect.DeepEqual(f, again) {
			t.Error("a fixture captured from the loaded store differs")
		}

		if err := into.LoadFixture(t.Context(), f); err == nil || !strings.Contains(err.Error(), "not empty") {
			t.Errorf("a store in use took a fixture: %v", err)
		}

		// what is written next comes after all that was there
		if err := into.Dispatch(t.Context(), &replayfixture.Note{CommandBase: loom.CommandBase{Namespace: replayfixture.Namespace, AggregateID: replayfixture.Release.ID}, Noted: replayfixture.Noted{Kind: "later"}}); err != nil {
			t.Fatal(err)
		}
		if n := len(captured(t, into, f.At).Tables["loom_events"]); n != len(f.Tables["loom_events"])+1 {
			t.Errorf("%d events after one more", n)
		}
		if head := captured(t, into, f.At).Head; head != f.Head+1 {
			t.Errorf("the next event took global_seq %d, want %d", head, f.Head+1)
		}
	})
}

// TestReplayFixtureTableNames: a fixture is a file from elsewhere. Only tables
// and columns of a fixture get into the SQL that loads it.
func TestReplayFixtureTableNames(t *testing.T) {
	c := replayClient(t, e2e.ResourceStore{SQLitePath: t.TempDir() + "/loom.db"}, replayfixture.NewOutside(time.Now()))
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	f := &loom.InstanceFixture{Format: loom.InstanceFixtureFormat, Service: replayfixture.Service, Instances: []loom.ChildRef{replayfixture.Release}}
	for table, row := range map[string]loom.FixtureRow{
		"loom_events; DROP TABLE loom_events": {},
		"loom_records":                        {"service": json.RawMessage(`"x"`)},
		"loom_settings":                       {`service") VALUES (1) --`: json.RawMessage(`"x"`)},
	} {
		f.Tables = map[string][]loom.FixtureRow{table: {row}}
		if err := c.LoadFixture(t.Context(), f); err == nil {
			t.Errorf("a fixture with %q and columns %v was loaded", table, slices.Collect(maps.Keys(row)))
		}
	}
	f.Tables, f.Service = nil, "other"
	if err := c.LoadFixture(t.Context(), f); err == nil {
		t.Error("another service's fixture was loaded")
	}
}

const (
	madeStore   = "replayfixture/testdata/release.v0.223.0.sqlite.gz"
	madeFixture = "replayfixture/testdata/release.v0.223.0.json"
	// madePostgres makes the PostgreSQL store that v0.223.0 left.
	madePostgres = "replayfixture/testdata/release.v0.223.0.postgres.sql.gz"
)

// madeAt is the time of the capture: five minutes after the release was opened.
// v0.223.0 did all its work in the first second.
var madeAt = time.Date(2026, 3, 2, 9, 5, 0, 0, time.UTC)

func committed(t *testing.T) *loom.InstanceFixture {
	t.Helper()
	raw, err := os.ReadFile(madeFixture)
	if err != nil {
		t.Fatal(err)
	}
	var f loom.InstanceFixture
	if err := json.Unmarshal(raw, &f); err != nil {
		t.Fatal(err)
	}
	return &f
}

// compact is a fixture without the layout of its file.
func compact(t *testing.T, f *loom.InstanceFixture) []byte {
	t.Helper()
	raw, err := json.Marshal(f)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// unpacked is the content of a committed file that is compressed.
func unpacked(t *testing.T, name string) []byte {
	t.Helper()
	packed, err := os.Open(name)
	if err != nil {
		t.Fatal(err)
	}
	defer packed.Close()
	r, err := gzip.NewReader(packed)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// TestReplayFixtureMadeByV0223: the committed fixture is what this release
// captures of the store that v0.223.0 left, without migrating it, and it holds
// everything it is there for. testdata/README.md says how the store was made.
func TestReplayFixtureMadeByV0223(t *testing.T) {
	store := e2e.ResourceStore{SQLitePath: t.TempDir() + "/made.db"}
	if err := os.WriteFile(store.SQLitePath, unpacked(t, madeStore), 0o600); err != nil {
		t.Fatal(err)
	}
	if slices.Contains(openRaw(t, store).tables(t), "loom_dismissed_letters") {
		t.Error("v0.223.0 did not have loom_dismissed_letters: a later release migrated the store")
	}
	c := replayClient(t, store, replayfixture.NewOutside(madeAt))
	f := captured(t, c, madeAt)
	if os.Getenv("LOOM_REPLAY_CAPTURE") == "write" {
		raw, err := json.MarshalIndent(f, "", "\t")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(madeFixture, append(raw, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if !bytes.Equal(compact(t, committed(t)), compact(t, f)) {
		t.Fatalf("%s is not what is captured of %s: see the README there", madeFixture, madeStore)
	}

	// what must be in it, read back through the client's own API, which needs
	// the columns of this release
	ctx, in := t.Context(), replayfixture.Release
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	due, found, err := c.LoopDue(ctx, in.Aggregate, in.Namespace, in.ID)
	if err != nil || !found || !slices.ContainsFunc(due.Waits, func(w loom.Wait) bool {
		return w.Name == "customer" && w.Deadline.Equal(time.Date(2026, 3, 5, 9, 0, 0, 0, time.UTC))
	}) {
		t.Errorf("no open wait: %+v, %v", due.Waits, err)
	}
	approval, err := c.Approval(ctx, in.Aggregate, in.Namespace, in.ID, "ship")
	if err != nil || approval == nil || approval.Status != loom.ApprovalOpen {
		t.Errorf("no open approval: %+v, %v", approval, err)
	}
	if !slices.Contains(f.Instances, replayfixture.Step) || slices.Contains(f.Instances, replayfixture.Bystander) {
		t.Errorf("captured %v, want the release and the step it supervises", f.Instances)
	}
	b, found, err := c.OperationRunControl(ctx, in, "B")
	if err != nil || !found || b.Joined {
		t.Errorf("no open operation: %+v, %v", b, err)
	} else if got, want := []any{b.Children[0].Status, b.Children[1].Status, b.Controls["soak"]}, []any{loom.OperationSucceeded, loom.OperationRunning, loom.OperationChildPaused}; !slices.Equal(got, want) {
		t.Errorf("the children of B are %v, want %v", got, want)
	}
	if repair, found, err := c.OperationRepair(ctx, in, "sha256:A"); err != nil || !found || repair.ReplacementID != "B" {
		t.Errorf("no repair of A by B: %+v, %v", repair, err)
	}
	doubt := map[string]bool{}
	timers := map[string]bool{}
	for _, row := range f.Tables["loom_effects"] {
		if string(row["status"]) == `"running"` {
			doubt[string(row["key"])] = true
		}
	}
	for _, row := range f.Tables["loom_timers"] {
		timers[string(row["command_type"])] = true
	}
	if !doubt[`"audit"`] || !doubt[`"announce"`] {
		t.Errorf("effects in doubt: %v", doubt)
	}
	if !timers[`"Note"`] || !timers[`"loom:retry"`] {
		t.Errorf("timers: %v", timers)
	}

	// Every time comes from the simulated clock, which ran from 09:00 on 2 March.
	var walk func(path string, v any)
	walk = func(path string, v any) {
		switch v := v.(type) {
		case map[string]any:
			for k, x := range v {
				walk(path+"."+k, x)
			}
		case []any:
			for _, x := range v {
				walk(path, x)
			}
		case string:
			var inner any
			if at, err := time.Parse(time.RFC3339Nano, v); err == nil && !at.IsZero() {
				if at.Before(madeAt.Add(-5*time.Minute)) || at.After(madeAt.Add(100*time.Hour)) {
					t.Errorf("%s is %s", path, v)
				}
			} else if strings.HasPrefix(v, "{") || strings.HasPrefix(v, "[") {
				if json.Unmarshal([]byte(v), &inner) == nil {
					walk(path, inner)
				}
			}
		}
	}
	raw, err := json.Marshal(f.Tables)
	if err != nil {
		t.Fatal(err)
	}
	var tree any
	if err := json.Unmarshal(raw, &tree); err != nil {
		t.Fatal(err)
	}
	walk("tables", tree)
	for table, rows := range f.Tables {
		raw, err := json.Marshal(rows)
		if err != nil {
			t.Fatal(err)
		}
		// The guide says so: the outbox holds what the bus gets, opened.
		if got := strings.Contains(string(raw), replayfixture.Customer); got != (table == "loom_outbox") {
			t.Errorf("a @pii field in plain text in %s: %t", table, got)
		}
	}
}
