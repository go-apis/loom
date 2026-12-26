package loom

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/sdl"
)

// shapeEdit is version 2 of its event. Version 1 called the title a name.
type shapeEdit struct {
	Title string `json:"title"`
	Count int    `json:"count"`
	Owner string `json:"owner"`
	Tin   string `json:"tin"`
}

func (*shapeEdit) LoomEvent() string { return "Edited" }

type shapeEditCmd struct{ CommandBase }

func (*shapeEditCmd) LoomCommand() string { return "Edit" }

// shapeState folds into a state of the type T.
type shapeState[T any] struct {
	V    T
	fold func(*T, *shapeEdit)
}

func (s *shapeState[T]) Fold(_ string, data any) error {
	s.fold(&s.V, data.(*shapeEdit))
	return nil
}
func (s *shapeState[T]) MarshalJSON() ([]byte, error)    { return json.Marshal(s.V) }
func (s *shapeState[T]) UnmarshalJSON(data []byte) error { return json.Unmarshal(data, &s.V) }

func shapeOf[T any](fold func(*T, *shapeEdit)) func() AggregateState {
	return func() AggregateState { return &shapeState[T]{fold: fold} }
}

// shapeBuild is one build of the service: its state as the schema declares
// it, the Go type of it, and what it must be after event n.
type shapeBuild struct {
	name, fields string
	sealed       []string
	state        func() AggregateState
	want         func(n int) string
}

var shapeBase = shapeBuild{"base", "title: string\n count: int\n tin: string @pii", []string{"tin"},
	shapeOf(func(s *struct {
		Title string `json:"title"`
		Count int    `json:"count"`
		Tin   string `json:"tin"`
	}, e *shapeEdit) {
		s.Title, s.Count, s.Tin = e.Title, e.Count, s.Tin+e.Tin
	}),
	func(n int) string {
		return fmt.Sprintf(`{"title":"title %d","count":%d,"tin":%q}`, n, n, shapeTins(n))
	}}

// Only the first event names the owner, and each event adds a digit to tin:
// both are lost by a fold that starts at the wrong snapshot.
func shapeTins(n int) string { return "123456789abcdefg"[:n] }

var shapeAdded = shapeBuild{"added", "title: string\n count: int\n tin: string @pii\n owner: string", []string{"tin"},
	shapeOf(func(s *struct {
		Title string `json:"title"`
		Count int    `json:"count"`
		Tin   string `json:"tin"`
		Owner string `json:"owner"`
	}, e *shapeEdit) {
		s.Title, s.Count, s.Tin, s.Owner = e.Title, e.Count, s.Tin+e.Tin, s.Owner+e.Owner
	}),
	func(n int) string {
		return fmt.Sprintf(`{"title":"title %d","count":%d,"tin":%q,"owner":"ada"}`, n, n, shapeTins(n))
	}}

var shapeChanges = []shapeBuild{shapeAdded,
	{"removed", "title: string\n tin: string @pii", []string{"tin"},
		shapeOf(func(s *struct {
			Title string `json:"title"`
			Tin   string `json:"tin"`
		}, e *shapeEdit) {
			s.Title, s.Tin = e.Title, s.Tin+e.Tin
		}),
		func(n int) string { return fmt.Sprintf(`{"title":"title %d","tin":%q}`, n, shapeTins(n)) }},
	{"renamed", "title: string\n count: int\n tax_id: string @pii", []string{"tax_id"},
		shapeOf(func(s *struct {
			Title string `json:"title"`
			Count int    `json:"count"`
			TaxId string `json:"tax_id"`
		}, e *shapeEdit) {
			s.Title, s.Count, s.TaxId = e.Title, e.Count, s.TaxId+e.Tin
		}),
		func(n int) string {
			return fmt.Sprintf(`{"title":"title %d","count":%d,"tax_id":%q}`, n, n, shapeTins(n))
		}},
	{"retyped", "title: string\n count: string\n tin: string @pii", []string{"tin"},
		shapeOf(func(s *struct {
			Title string `json:"title"`
			Count string `json:"count"`
			Tin   string `json:"tin"`
		}, e *shapeEdit) {
			s.Title, s.Count, s.Tin = e.Title, fmt.Sprint(e.Count), s.Tin+e.Tin
		}),
		func(n int) string {
			return fmt.Sprintf(`{"title":"title %d","count":"%d","tin":%q}`, n, n, shapeTins(n))
		}},
}

// client opens this build on a store. Its generated code has the fingerprint
// of the schema, or none, as code generated before there was one.
func (b shapeBuild) client(t testing.TB, store e2e.ResourceStore, blocks *testBlocks, generated bool) *Client {
	t.Helper()
	keys, err := LocalKeys(bytes.Repeat([]byte("k"), 32))
	if err != nil {
		t.Fatal(err)
	}
	def := &AggregateDef{Name: "Doc", SnapshotEvery: 4, ArchiveDays: 1, StatePII: b.sealed, NewState: b.state}
	if generated {
		s, err := sdl.Parse("service shapes\naggregate Doc @snapshot(4) {\n state {\n " + b.fields + "\n }\n command Edit -> Edited\n event Edited { title: string }\n}\n")
		if err != nil {
			t.Fatal(err)
		}
		def.StateShape = s.StateShape(s.Aggregates[0])
	}
	def.Commands = []*CommandDef{{
		Name: "Edit", New: func() Command { return new(shapeEditCmd) }, Emits: []string{"Edited"},
		Handle: func(ctx context.Context, state AggregateState, cmd Command) ([]any, error) {
			raw, err := json.Marshal(state)
			if err != nil {
				return nil, err
			}
			var seen struct{ Title string }
			if err := json.Unmarshal(raw, &seen); err != nil {
				return nil, err
			}
			n := 0
			if seen.Title != "" {
				if _, err := fmt.Sscanf(seen.Title, "title %d", &n); err != nil {
					return nil, err
				}
				if string(raw) != b.want(n) {
					return nil, fmt.Errorf("%s: the handler was given %s, want %s", b.name, raw, b.want(n))
				}
			}
			e := &shapeEdit{Title: fmt.Sprintf("title %d", n+1), Count: n + 1, Tin: shapeTins(n + 1)[n:]}
			if n == 0 {
				e.Owner = "ada"
			}
			return []any{e}, nil
		},
	}}
	cfg := Config{DB: store.DB, SQLitePath: store.SQLitePath, Keys: keys, Registry: &Registry{
		Service: "shapes", Aggregates: []*AggregateDef{def},
		Events: []*EventDef{{Name: "Edited", SchemaVersion: 2, PII: []string{"tin"}, New: func() any { return new(shapeEdit) },
			Upcasts: map[int]UpcastFunc{1: func(data []byte) ([]byte, error) {
				var doc map[string]json.RawMessage
				if err := json.Unmarshal(data, &doc); err != nil {
					return nil, err
				}
				doc["title"] = doc["name"]
				return json.Marshal(doc)
			}}}},
	}}
	if blocks != nil {
		cfg.ArchiveStore, cfg.ArchiveOffload, cfg.ArchiveCacheBytes = blocks, true, -1
	}
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if s, ok := c.db.(*sqliteStorage); ok {
		t.Cleanup(func() { s.db.Close() })
	}
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return c
}

func shapeEdits(t testing.TB, c *Client, id uuid.UUID, n int) {
	t.Helper()
	for range n {
		if err := c.Dispatch(t.Context(), &shapeEditCmd{CommandBase{Namespace: "default", AggregateID: id}}); err != nil {
			t.Fatal(err)
		}
	}
}

// checkShapeLoads loads the state in every way there is: through the pool, and
// in a transaction with the combined read of PostgreSQL and the separate ones.
func checkShapeLoads(t testing.TB, c *Client, id uuid.UUID, version int, want string) {
	t.Helper()
	ctx := t.Context()
	tx, err := c.db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if c.pool != nil && nativePGTx(tx) == nil {
		t.Fatal("this transaction does not take the combined read")
	}
	reads := []struct {
		name string
		q    querier
	}{{"transaction", tx}, {"separate reads", serialAppendTx{tx}}}
	if c.pool != nil {
		// SQLite's one writer is the transaction above
		reads = append(reads, struct {
			name string
			q    querier
		}{"pool", c.db})
	}
	for _, r := range reads {
		state, v, err := c.loadState(ctx, r.q, c.reg.Aggregates[0], "default", id)
		if err != nil {
			t.Fatalf("%s: %v", r.name, err)
		}
		raw, err := json.Marshal(state)
		if err != nil || v != version || string(raw) != want {
			t.Fatalf("%s: version %d, %s (%v)\nwant version %d, %s", r.name, v, raw, err, version, want)
		}
	}
}

type shapeRow struct {
	version, shapeVersion int
	shape, state          string
}

func snapshotRow(t testing.TB, c *Client, id uuid.UUID) shapeRow {
	t.Helper()
	var r shapeRow
	if err := c.db.QueryRow(t.Context(), `SELECT version, COALESCE(shape_version, 0), COALESCE(shape, ''), state FROM loom_snapshots WHERE aggregate_id=$1`, id).
		Scan(&r.version, &r.shapeVersion, &r.shape, &r.state); err != nil {
		t.Fatal(err)
	}
	return r
}

// storeAsVersion1 leaves the stream's first event as a build from before the
// title was renamed wrote it.
func storeAsVersion1(t testing.TB, c *Client, id uuid.UUID) {
	t.Helper()
	var data []byte
	if err := c.db.QueryRow(t.Context(), `SELECT data FROM loom_events WHERE aggregate_id=$1 AND version=1`, id).Scan(&data); err != nil {
		t.Fatal(err)
	}
	old := strings.Replace(string(data), `"title"`, `"name"`, 1)
	if old == string(data) {
		t.Fatalf("no title in %s", data)
	}
	pagingExec(t, c.db, `UPDATE loom_events SET schema_version=1, data=$2 WHERE aggregate_id=$1 AND version=1`, id, old)
}

func archiveShapeEvents(t testing.TB, c *Client, want int) {
	t.Helper()
	pagingExec(t, c.db, "UPDATE loom_events SET at=$1", nowUTC().Add(-48*time.Hour))
	if n, err := c.ArchiveEvents(t.Context(), "Doc"); err != nil || n != want {
		t.Fatalf("archived %d, want %d: %v", n, want, err)
	}
}

// TestASnapshotOfAnotherShapeIsRefolded: after a field was added, removed,
// renamed or given another type, the state comes from the events, including
// archived ones and one that needs an upcast, until the next due snapshot.
func TestASnapshotOfAnotherShapeIsRefolded(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, generated := range []bool{true, false} {
			for _, build := range shapeChanges {
				t.Run(fmt.Sprintf("%s/generated=%t", build.name, generated), func(t *testing.T) {
					blocks := new(testBlocks)
					id := uuid.New()
					before := shapeBase.client(t, store, blocks, generated)
					pagingExec(t, before.db, "DELETE FROM loom_events")
					pagingExec(t, before.db, "DELETE FROM loom_snapshots")
					shapeEdits(t, before, id, 1)
					storeAsVersion1(t, before, id)
					shapeEdits(t, before, id, 3)
					archiveShapeEvents(t, before, 4)
					shapeEdits(t, before, id, 1)
					saved := snapshotRow(t, before, id)
					if saved.version != 4 || saved.shapeVersion != 4 || saved.shape == "" {
						t.Fatalf("saved %+v", saved)
					}
					reads := blocks.reads.Load()
					checkShapeLoads(t, before, id, 5, shapeBase.want(5))
					if n := blocks.reads.Load() - reads; n != 0 {
						t.Fatalf("a snapshot of the same shape was not used: %d archive reads", n)
					}

					after := build.client(t, store, blocks, generated)
					checkShapeLoads(t, after, id, 5, build.want(5))
					if blocks.reads.Load() == reads {
						t.Fatal("the archived events were not read")
					}
					shapeEdits(t, after, id, 2)
					if row := snapshotRow(t, after, id); row != saved {
						t.Fatalf("replaced before it was due: %+v", row)
					}
					checkShapeLoads(t, after, id, 7, build.want(7))
					shapeEdits(t, after, id, 1)
					row := snapshotRow(t, after, id)
					if row.version != 8 || row.shapeVersion != 8 || row.shape == "" || row.shape == saved.shape {
						t.Fatalf("not replaced when due: %+v", row)
					}
					reads = blocks.reads.Load()
					checkShapeLoads(t, after, id, 8, build.want(8))
					shapeEdits(t, after, id, 1)
					if n := blocks.reads.Load() - reads; n != 0 {
						t.Fatalf("the new snapshot is not used: %d archive reads", n)
					}
					// The build before the change is as strict about this one.
					checkShapeLoads(t, before, id, 9, shapeBase.want(9))
				})
			}
		}
	})
}

// The two statements about snapshots as v0.223.0 has them.
const (
	oldReadSnapshot = `
	SELECT version, state FROM loom_snapshots
	WHERE service=$1 AND namespace=$2 AND aggregate_type=$3 AND aggregate_id=$4`
	oldWriteSnapshot = `
		INSERT INTO loom_snapshots (service, namespace, aggregate_type, aggregate_id, version, state)
		VALUES ($1,$2,$3,$4,$5,$6)
		ON CONFLICT (service, namespace, aggregate_type, aggregate_id)
		DO UPDATE SET version = EXCLUDED.version, state = EXCLUDED.state`
)

// olderBuild makes a client read and write snapshots as v0.223.0 does.
type olderBuild struct{ Storage }

func (s olderBuild) Begin(ctx context.Context) (Tx, error) {
	tx, err := s.Storage.Begin(ctx)
	return olderBuildTx{tx}, err
}

type olderBuildTx struct{ Tx }

func (tx olderBuildTx) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	if strings.Contains(sql, "FROM loom_snapshots") {
		return tx.Tx.QueryRow(ctx, oldReadSnapshot, args[:4]...)
	}
	return tx.Tx.QueryRow(ctx, sql, args...)
}

func (tx olderBuildTx) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	if strings.Contains(sql, "INSERT INTO loom_snapshots") {
		return tx.Tx.Exec(ctx, oldWriteSnapshot, args[:6]...)
	}
	return tx.Tx.Exec(ctx, sql, args...)
}

// TestAnOlderBuildMayWriteSnapshots: a build from before the fingerprint has
// the stream first, and again after a rollback. Its upsert keeps the
// fingerprint that a newer build left, beside a state that is not of it.
func TestAnOlderBuildMayWriteSnapshots(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		id := uuid.New()
		blocks := new(testBlocks)
		older := shapeBase.client(t, store, blocks, false)
		older.db = olderBuild{older.db}
		pagingExec(t, older.db, "ALTER TABLE loom_snapshots DROP COLUMN shape")
		pagingExec(t, older.db, "ALTER TABLE loom_snapshots DROP COLUMN shape_version")
		shapeEdits(t, older, id, 4)

		newer := shapeAdded.client(t, store, blocks, true)
		if row := snapshotRow(t, newer, id); row.version != 4 || row.shape != "" || row.shapeVersion != 0 {
			t.Fatalf("after the first older build: %+v", row)
		}
		checkShapeLoads(t, newer, id, 4, shapeAdded.want(4))
		shapeEdits(t, newer, id, 4)
		first := snapshotRow(t, newer, id)
		if first.version != 8 || first.shapeVersion != 8 || !strings.Contains(first.state, "ada") {
			t.Fatalf("after the first newer build: %+v", first)
		}

		// It loads the newer snapshot, whose fields it all knows.
		shapeEdits(t, older, id, 4)
		row := snapshotRow(t, newer, id)
		if row.version != 12 || row.shape != first.shape || row.shapeVersion != 8 || strings.Contains(row.state, "ada") {
			t.Fatalf("after the second older build: %+v", row)
		}

		checkShapeLoads(t, newer, id, 12, shapeAdded.want(12))
		shapeEdits(t, newer, id, 3) // the last before one is due
		checkShapeLoads(t, newer, id, 15, shapeAdded.want(15))
		archiveShapeEvents(t, newer, 15)
		shapeEdits(t, newer, id, 1)
		if row := snapshotRow(t, newer, id); row.version != 16 || row.shapeVersion != 16 || row.shape != first.shape || !strings.Contains(row.state, "ada") {
			t.Fatalf("after the second newer build: %+v", row)
		}
		reads := blocks.reads.Load()
		checkShapeLoads(t, newer, id, 16, shapeAdded.want(16))
		if n := blocks.reads.Load() - reads; n != 0 {
			t.Fatalf("its own snapshot is not used: %d archive reads", n)
		}
	})
}

// TestSnapshotShapeWithProtectedFields: whether a field is sealed is part of
// the shape. A snapshot from when it was @pii would otherwise put ciphertext
// into the state, and one from before would leave the field readable at rest.
func TestSnapshotShapeWithProtectedFields(t *testing.T) {
	sealed := shapeBase
	sealed.name, sealed.fields, sealed.sealed = "sealed", "title: string @pii\n count: int\n tin: string @pii", []string{"tin", "title"}
	plain := shapeBase
	plain.name, plain.fields, plain.sealed = "plain", "title: string\n count: int\n tin: string", nil

	eachCode := func(t *testing.T, test func(t *testing.T, generated bool)) {
		for _, generated := range []bool{true, false} {
			t.Run(fmt.Sprintf("generated=%t", generated), func(t *testing.T) { test(t, generated) })
		}
	}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		eachCode(t, func(t *testing.T, generated bool) {
			for _, build := range []shapeBuild{sealed, plain} {
				t.Run(build.name, func(t *testing.T) {
					id := uuid.New()
					shapeEdits(t, shapeBase.client(t, store, nil, generated), id, 5)
					c := build.client(t, store, nil, generated)
					checkShapeLoads(t, c, id, 5, build.want(5))
					shapeEdits(t, c, id, 3)
					row := snapshotRow(t, c, id)
					if row.version != 8 || strings.Contains(row.state, "title 8") != (build.name == "plain") ||
						strings.Contains(row.state, shapeTins(8)) != (build.name == "plain") {
						t.Fatalf("at rest: %+v", row)
					}
					checkShapeLoads(t, build.client(t, store, nil, generated), id, 8, build.want(8))
				})
			}
			t.Run("shredded", func(t *testing.T) {
				id := uuid.New()
				shapeEdits(t, shapeBase.client(t, store, nil, generated), id, 5)
				c := shapeAdded.client(t, store, nil, generated)
				if err := c.Shred(t.Context(), "default", id); err != nil {
					t.Fatal(err)
				}
				checkShapeLoads(t, c, id, 5, `{"title":"title 5","count":5,"tin":"","owner":"ada"}`)
			})
		})
	})
}

// BenchmarkSnapshotRefold loads a stream once from a snapshot at its last
// event, and once from its events, as every load does until the next due write
// after the state's shape changed.
func BenchmarkSnapshotRefold(b *testing.B) {
	for _, store := range []string{"postgres", "sqlite"} {
		b.Run(store, func(b *testing.B) {
			c := shapeBase.client(b, e2e.BenchmarkStore(b, store), nil, true)
			agg := c.reg.Aggregates[0]
			// Without sealed fields the fold itself is what is measured.
			agg.StatePII, c.reg.Events[0].PII = nil, nil
			for _, size := range []int{100, 1000, 10000, 100000} {
				id := uuid.New()
				tx, err := c.db.Begin(b.Context())
				if err != nil {
					b.Fatal(err)
				}
				defer tx.Rollback(b.Context())
				for first := 1; first <= size; first += 500 {
					var events []*Event
					for v := first; v < first+500 && v <= size; v++ {
						events = append(events, &Event{Service: "shapes", Namespace: "default", AggregateType: "Doc", AggregateID: id,
							Version: v, Type: "Edited", SchemaVersion: 2, At: nowUTC(), Data: &shapeEdit{Title: "a title of some length", Count: v, Owner: "ada"}})
					}
					if err := c.appendEvents(b.Context(), tx, events); err != nil {
						b.Fatal(err)
					}
				}
				if err := c.writeSnapshot(b.Context(), tx, agg, "default", id, []byte(`{"title":"a title of some length","count":1,"tin":""}`), size, agg.StateShape); err != nil {
					b.Fatal(err)
				}
				if err := tx.Commit(b.Context()); err != nil {
					b.Fatal(err)
				}
				// without statistics PostgreSQL reads the whole table
				pagingExec(b, c.db, "ANALYZE")
				for _, mode := range []string{"snapshot", "events"} {
					b.Run(fmt.Sprintf("events=%d/from=%s", size, mode), func(b *testing.B) {
						shape := agg.StateShape
						defer func() { agg.StateShape = shape }()
						if mode == "events" {
							agg.StateShape = "another"
						}
						b.ReportAllocs()
						for b.Loop() {
							if _, v, err := c.loadState(b.Context(), c.db, agg, "default", id); err != nil || v != size {
								b.Fatal(v, err)
							}
						}
					})
				}
			}
		})
	}
}
