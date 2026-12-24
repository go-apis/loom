package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"
)

func g07Config(t testing.TB, store string) Config {
	t.Helper()
	cfg := Config{
		Registry:   sqtRegistry(sqtColumns),
		Generation: -1,
		Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	if store == "sqlite" {
		cfg.SQLitePath = filepath.Join(t.TempDir(), "g07.db")
	} else {
		cfg.DB = checkpointPG(t, nil)
	}
	return cfg
}

func g07Open(t testing.TB, cfg Config) *Client {
	t.Helper()
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if s, ok := c.db.(*sqliteStorage); ok {
		t.Cleanup(func() { _ = s.db.Close() })
	}
	return c
}

func g07Migrate(t testing.TB, cfg Config) *Client {
	t.Helper()
	c := g07Open(t, cfg)
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return c
}

func g07State(name string) sqtState {
	return sqtState{Name: name, N: 9007199254740993, Score: 2.5, Done: true,
		Ref: uuid.UUID{15: 42}, At: time.Date(2026, 3, 4, 5, 6, 7, 123456000, time.UTC), Tags: []string{"demo"}}
}

func g07Set(t testing.TB, c *Client, ns string, id uuid.UUID, name string) {
	t.Helper()
	if err := c.Dispatch(t.Context(), &sqtSetThing{NS: ns, ID: id, State: g07State(name)}); err != nil {
		t.Fatal(err)
	}
}

func g07Enable(t testing.TB, c *Client, namespace string) ProjectionPageRequest {
	t.Helper()
	if err := c.EnableProjectionPaging(t.Context(), "ThingViews", namespace); err != nil {
		t.Fatal(err)
	}
	return ProjectionPageRequest{Projection: "ThingViews", Namespace: namespace, Limit: 1}
}

func g07Drain(t testing.TB, c *Client, req *ProjectionPageRequest, local map[uuid.UUID]string) []ProjectionChange {
	t.Helper()
	var changes []ProjectionChange
	for {
		p := readPaging(t, c, *req)
		for _, change := range p.Changes {
			if change.Deleted {
				if change.Data != nil {
					t.Fatalf("tombstone with data: %+v", change)
				}
				delete(local, change.ID)
			} else {
				local[change.ID] = string(change.Data)
			}
		}
		changes = append(changes, p.Changes...)
		req.Cursor = p.Cursor
		if !p.More {
			return changes
		}
	}
}

func g07Parity(t testing.TB, c *Client, ns string, local map[uuid.UUID]string) {
	t.Helper()
	rows, err := c.QueryEntities(t.Context(), "ThingView", Query{Namespace: ns, Limit: MaxPage})
	if err != nil {
		t.Fatal(err)
	}
	full := make(map[uuid.UUID]string, len(rows))
	for _, row := range rows {
		id, err := uuid.Parse(row.ID)
		if err != nil {
			t.Fatal(err)
		}
		full[id] = string(row.Data)
	}
	if !reflect.DeepEqual(full, local) {
		t.Fatalf("full read = %v, local copy = %v", full, local)
	}
}

func TestWorkflowG07TypedWindows(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c := g07Migrate(t, g07Config(t, store))
		ctx := t.Context()
		a, b, d := uuid.UUID{15: 1}, uuid.UUID{15: 2}, uuid.UUID{15: 3}
		const west, east = "west", "east"
		g07Set(t, c, west, a, "A")
		g07Set(t, c, west, b, "B")
		g07Set(t, c, east, b, "East B")
		sqtCatchUp(t, ctx, c)
		left, right := g07Enable(t, c, west), g07Enable(t, c, east)
		westRows, eastRows := map[uuid.UUID]string{}, map[uuid.UUID]string{}
		g07Drain(t, c, &right, eastRows)
		g07Parity(t, c, east, eastRows)

		first := readPaging(t, c, left)
		if !first.More || len(first.Changes) != 1 || first.Changes[0].ID != a {
			t.Fatal(first)
		}
		westRows[a], left.Cursor = string(first.Changes[0].Data), first.Cursor
		var state sqtState
		err := json.Unmarshal(first.Changes[0].Data, &state)
		state.At = state.At.UTC()
		if err != nil || !reflect.DeepEqual(state, g07State("A")) {
			t.Fatalf("typed page payload: %s, err=%v", first.Changes[0].Data, err)
		}

		// B is pending in the old window. Two edits coalesce in the next
		// window, alongside the new D and A's committed deletion.
		g07Set(t, c, west, b, "B2")
		sqtCatchUp(t, ctx, c)
		g07Set(t, c, west, b, "B3")
		g07Set(t, c, west, d, "D")
		sqtCatchUp(t, ctx, c)
		if _, err := c.DeleteStream(ctx, west, a); err != nil {
			t.Fatal(err)
		}
		oldWindow := readPaging(t, c, left)
		if len(oldWindow.Changes) != 0 || oldWindow.More || oldWindow.Cursor == left.Cursor {
			t.Fatal(oldWindow)
		}
		left.Cursor = oldWindow.Cursor
		changes := g07Drain(t, c, &left, westRows)
		if len(changes) != 3 || changes[0].Revision >= changes[1].Revision || changes[1].Revision >= changes[2].Revision ||
			!changes[2].Deleted || changes[2].ID != a {
			t.Fatalf("next window: %+v", changes)
		}
		g07Parity(t, c, west, westRows)
		if p := readPaging(t, c, right); p.Cursor != right.Cursor || len(p.Changes) != 0 {
			t.Fatal(p)
		}
		right.Cursor = left.Cursor
		if _, err := c.ReadProjectionPage(ctx, right); !errors.Is(err, ErrStaleProjectionCursor) {
			t.Fatal(err)
		}
	})
}

func g07Stale(t testing.TB, c *Client, req ProjectionPageRequest) {
	t.Helper()
	p, err := c.ReadProjectionPage(t.Context(), req)
	if !errors.Is(err, ErrStaleProjectionCursor) || len(p.Changes) != 0 || p.Cursor != "" {
		t.Fatalf("wanted stale cursor, got %+v, %v", p, err)
	}
}

func TestWorkflowG07RestartAndRebuild(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		cfg := g07Config(t, store)
		c := g07Migrate(t, cfg)
		ctx := t.Context()
		const ns = "west'$9::uuid"
		a, b := uuid.UUID{15: 1}, uuid.UUID{15: 2}
		g07Set(t, c, ns, a, "A")
		g07Set(t, c, ns, b, "B")
		sqtCatchUp(t, ctx, c)
		r := g07Enable(t, c, ns)
		first := readPaging(t, c, r)
		if !first.More || len(first.Changes) != 1 {
			t.Fatal(first)
		}
		if s, ok := c.db.(*sqliteStorage); ok {
			if err := s.db.Close(); err != nil {
				t.Fatal(err)
			}
		}
		c = g07Open(t, cfg)
		r.Cursor = first.Cursor
		local := map[uuid.UUID]string{a: string(first.Changes[0].Data)}
		if changes := g07Drain(t, c, &r, local); len(changes) != 1 || changes[0].ID != b {
			t.Fatal(changes)
		}
		g07Parity(t, c, ns, local)

		// The online switch must fold the pending event and remove an
		// unlogged row. The scoped triggers still track writes after both rebuilds.
		g07Set(t, c, ns, a, "A2")
		orphan := uuid.New()
		g07Write(t, c, c.db, ns, orphan, "unlogged")
		if err := c.RebuildOnline(ctx, r.Projection, nil); err != nil {
			t.Fatal(err)
		}
		g07Stale(t, c, r)
		r.Cursor = ""
		clear(local)
		g07Drain(t, c, &r, local)
		g07Parity(t, c, ns, local)
		var updated sqtState
		if err := json.Unmarshal([]byte(local[a]), &updated); err != nil || updated.Name != "A2" || local[orphan] != "" {
			t.Fatalf("online rebuild: %+v, %v", local, err)
		}
		beforeOffline := maps.Clone(local)
		if err := c.Rebuild(ctx, r.Projection); err != nil {
			t.Fatal(err)
		}
		g07Stale(t, c, r)
		sqtCatchUp(t, ctx, c)
		r.Cursor = ""
		clear(local)
		g07Drain(t, c, &r, local)
		g07Parity(t, c, ns, local)
		if !maps.Equal(local, beforeOffline) {
			t.Fatalf("offline rebuild returned %v, want %v", local, beforeOffline)
		}
		g07Set(t, c, ns, b, "B2")
		sqtCatchUp(t, ctx, c)
		if changes := g07Drain(t, c, &r, local); len(changes) != 1 || changes[0].ID != b {
			t.Fatal(changes)
		}
		g07Parity(t, c, ns, local)
		if _, err := c.Reset(ctx); err != nil {
			t.Fatal(err)
		}
		g07Stale(t, c, r)
		r.Cursor = ""
		empty := readPaging(t, c, r)
		if len(empty.Changes) != 0 || empty.Cursor == "" || empty.More {
			t.Fatal(empty)
		}
		r.Cursor = empty.Cursor
		clear(local)
		g07Write(t, c, c.db, ns, a, "after reset")
		if changes := g07Drain(t, c, &r, local); len(changes) != 1 || changes[0].ID != a || changes[0].Revision != 1 {
			t.Fatal(changes)
		}
		g07Parity(t, c, ns, local)
	})
}

func g07Write(t testing.TB, c *Client, q executor, ns string, id uuid.UUID, name string) {
	t.Helper()
	table := c.tables["ThingView"]
	state := g07State(name)
	args, err := table.upsertArgs(c.reg.Service, ns, id, &state)
	if err != nil {
		t.Fatal(err)
	}
	pagingExec(t, q, table.upsert, args...)
}

func TestWorkflowG07TypedRollbackAndCheckpoint(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c := g07Migrate(t, g07Config(t, store))
		ctx := t.Context()
		r := g07Enable(t, c, "west")
		r.Cursor = readPaging(t, c, r).Cursor
		id := uuid.New()
		tx, err := c.db.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(ctx)
		g07Write(t, c, tx, r.Namespace, id, "pending")
		inTx := withTxReader(ctx, c, tx)
		p, err := c.ReadProjectionPage(inTx, r)
		if err != nil || len(p.Changes) != 1 || p.Changes[0].ID != id {
			t.Fatal(p, err)
		}
		if p := readPaging(t, c, r); len(p.Changes) != 0 || p.Cursor != r.Cursor {
			t.Fatal(p)
		}
		if err := tx.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
		if p := readPaging(t, c, r); len(p.Changes) != 0 || p.Cursor != r.Cursor {
			t.Fatal(p)
		}

		g07Set(t, c, r.Namespace, id, "durable")
		r.MinSeq, err = c.Head(ctx)
		if err != nil || r.MinSeq <= 0 {
			t.Fatal(r.MinSeq, err)
		}
		short, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		defer cancel()
		if p, err := c.ReadProjectionPage(short, r); !errors.Is(err, context.DeadlineExceeded) || p.Cursor != "" || len(p.Changes) != 0 {
			t.Fatal(p, err)
		}
		sqtCatchUp(t, ctx, c)
		p = readPaging(t, c, r)
		if len(p.Changes) != 1 || p.Changes[0].ID != id || p.Changes[0].Revision != 1 {
			t.Fatal(p)
		}
	})
}

func TestWorkflowG07TypedPolicyAndRemap(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		cfg := g07Config(t, store)
		c := g07Migrate(t, cfg)
		ctx := t.Context()
		r := g07Enable(t, c, "west")
		id := uuid.New()
		g07Set(t, c, r.Namespace, id, "public")
		sqtCatchUp(t, ctx, c)
		before := readPaging(t, c, r)
		if len(before.Changes) != 1 {
			t.Fatal(before)
		}
		serviceOnlyCfg := cfg
		serviceOnlyCfg.Registry = &Registry{Service: c.reg.Service}
		serviceOnly := g07Open(t, serviceOnlyCfg)
		if p, err := serviceOnly.ReadTrustedProjectionPage(ctx, r); err == nil || len(p.Changes) != 0 || p.Cursor != "" {
			t.Fatalf("registry-free typed read: %+v, %v", p, err)
		}
		// Additive migration leaves an undeclared live column alone. It is
		// outside the payload shape that typed paging can disclose.
		pagingExec(t, c.db, `ALTER TABLE loom_t_sqt_thing_view ADD COLUMN internal_note text`)
		pagingExec(t, c.db, `UPDATE loom_t_sqt_thing_view SET internal_note='internal'`)
		if p := readPaging(t, c, r); len(p.Changes) != 1 || string(p.Changes[0].Data) != string(before.Changes[0].Data) {
			t.Fatal(p)
		}
		for _, tc := range []struct {
			name   string
			change func(*Registry)
		}{
			{"projection PII", func(r *Registry) { r.Projections[0].PII = []string{"name"} }},
			{"read role", func(r *Registry) { r.Projections[0].EntityReadRoles = []string{"staff"} }},
			{"read allow", func(r *Registry) { r.Projections[0].EntityReadAllow = []Rule{{}} }},
			{"field allow", func(r *Registry) { r.Projections[0].EntityFieldAllow = map[string][]Rule{"name": {{}}} }},
			{"input PII", func(r *Registry) { r.Events[0].PII = []string{"name"} }},
			{"duplicate producer", func(r *Registry) {
				p := *r.Projections[0]
				p.Name = "Other"
				r.Projections = append(r.Projections, &p)
			}},
			{"aggregate mirror", func(r *Registry) { r.Projections[0].Entity = "Thing" }},
			{"changed columns", func(r *Registry) { r.Tables[1].Columns = sqtColumns[:len(sqtColumns)-1] }},
			{"missing projection", func(r *Registry) { r.Projections = nil }},
		} {
			t.Run(tc.name, func(t *testing.T) {
				changed := cfg
				changed.Registry = sqtRegistry(sqtColumns)
				client := g07Open(t, changed)
				// Exercise the read-time registry checks even for declarations
				// whose normal startup would already require a key provider.
				tc.change(changed.Registry)
				for _, read := range []func(context.Context, ProjectionPageRequest) (ProjectionPage, error){client.ReadProjectionPage, client.ReadTrustedProjectionPage} {
					if p, err := read(t.Context(), r); err == nil || len(p.Changes) != 0 || p.Cursor != "" {
						t.Fatalf("read after %s: %+v, %v", tc.name, p, err)
					}
				}
				if tc.name != "changed columns" {
					if err := client.EnableProjectionPaging(t.Context(), r.Projection, r.Namespace); err == nil {
						t.Fatal("enabled an ineligible projection")
					}
				}
			})
		}
		r.Cursor = before.Cursor
		remap := cfg
		remap.Registry = sqtRegistry(sqtColumns)
		remap.Registry.Tables = remap.Registry.Tables[:1]
		doc := g07Open(t, remap)
		if p, err := doc.ReadProjectionPage(ctx, r); err == nil || len(p.Changes) != 0 || p.Cursor != "" {
			t.Fatal(p, err)
		}
		if err := doc.RebuildOnline(ctx, r.Projection, nil); err != nil {
			t.Fatal(err)
		}
		g07Enable(t, doc, r.Namespace)
		g07Stale(t, doc, r)
		r.Cursor = ""
		page := readPaging(t, doc, r)
		if len(page.Changes) != 1 || page.Changes[0].ID != id {
			t.Fatal(page)
		}
		if trusted, err := serviceOnly.ReadTrustedProjectionPage(ctx, r); err != nil || !reflect.DeepEqual(trusted, page) {
			t.Fatalf("registry-free document read: %+v, %v", trusted, err)
		}
		r.Cursor = page.Cursor
		g07Write(t, c, c.db, r.Namespace, uuid.New(), "retired source")
		if p := readPaging(t, doc, r); len(p.Changes) != 0 || p.Cursor != r.Cursor {
			t.Fatal(p)
		}
		if err := c.RebuildOnline(ctx, r.Projection, nil); err != nil {
			t.Fatal(err)
		}
		g07Enable(t, c, r.Namespace)
		g07Stale(t, c, r)
		r.Cursor = ""
		local := map[uuid.UUID]string{}
		if changes := g07Drain(t, c, &r, local); len(changes) != 1 || changes[0].ID != id {
			t.Fatal(changes)
		}
		pagingExec(t, doc.db, `UPDATE loom_entities SET data='{}' WHERE service=$1 AND namespace=$2 AND entity_type='ThingView'`, c.reg.Service, r.Namespace)
		if p := readPaging(t, c, r); len(p.Changes) != 0 || p.Cursor != r.Cursor {
			t.Fatal(p)
		}
	})
}

func TestWorkflowG07TypedConcurrentWriters(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		cfg := g07Config(t, store)
		c := g07Migrate(t, cfg)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		r := g07Enable(t, c, "west")
		r.Cursor = readPaging(t, c, r).Cursor
		a, b := uuid.New(), uuid.New()
		second := executor(c.db)
		var secondTx Tx
		var pid int
		if store == "postgres" {
			var err error
			secondTx, err = c.db.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer secondTx.Rollback(ctx)
			if err := secondTx.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&pid); err != nil {
				t.Fatal(err)
			}
			second = secondTx
		}
		first, err := c.db.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer first.Rollback(ctx)
		g07Write(t, c, first, r.Namespace, a, "first")
		table := c.tables["ThingView"]
		state := g07State("second")
		args, err := table.upsertArgs(c.reg.Service, r.Namespace, b, &state)
		if err != nil {
			t.Fatal(err)
		}
		started, finished := make(chan struct{}), make(chan struct{})
		var writeErr error
		go func() {
			defer close(finished)
			close(started)
			_, writeErr = second.Exec(ctx, table.upsert, args...)
			if writeErr == nil && secondTx != nil {
				writeErr = secondTx.Commit(ctx)
			}
		}()
		defer func() { _ = first.Rollback(ctx); <-finished }()
		<-started
		// PostgreSQL exposes the row-lock wait and permits independent
		// write transactions. SQLite serializes writers at the database.
		if secondTx != nil {
			for {
				var waiting bool
				if err := c.db.QueryRow(ctx, `SELECT cardinality(pg_blocking_pids($1))>0`, pid).Scan(&waiting); err != nil {
					t.Fatal(err)
				}
				if waiting {
					break
				}
				select {
				case <-finished:
					t.Fatalf("second writer completed before first commit: %v", writeErr)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-time.After(5 * time.Millisecond):
				}
			}
		}
		if p := readPaging(t, c, r); len(p.Changes) != 0 || p.Cursor != r.Cursor {
			t.Fatal(p)
		}
		if err := first.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		<-finished
		if writeErr != nil {
			t.Fatal(writeErr)
		}
		local := map[uuid.UUID]string{}
		changes := g07Drain(t, c, &r, local)
		if len(changes) != 2 || changes[0].ID != a || changes[0].Revision != 1 || changes[1].ID != b || changes[1].Revision != 2 {
			t.Fatal(changes)
		}
		g07Parity(t, c, r.Namespace, local)

		otherCfg := cfg
		otherCfg.Registry = sqtRegistry(sqtColumns)
		otherCfg.Registry.Service = "g07-other"
		other := g07Open(t, otherCfg)
		otherReq := g07Enable(t, other, r.Namespace)
		g07Write(t, other, other.db, r.Namespace, a, "other service")
		otherRows := map[uuid.UUID]string{}
		if changes := g07Drain(t, other, &otherReq, otherRows); len(changes) != 1 || changes[0].ID != a {
			t.Fatal(changes)
		}
		g07Parity(t, other, r.Namespace, otherRows)
		if p := readPaging(t, c, r); len(p.Changes) != 0 || p.Cursor != r.Cursor {
			t.Fatal(p)
		}
		g07Stale(t, other, r)

		// A key move is a tombstone for the old scope and an upsert in the new.
		east := g07Enable(t, c, "east")
		pagingExec(t, c.db, `UPDATE loom_t_sqt_thing_view SET namespace=$1 WHERE service=$2 AND namespace=$3 AND id=$4`,
			east.Namespace, c.reg.Service, r.Namespace, a)
		if changes := g07Drain(t, c, &r, local); len(changes) != 1 || !changes[0].Deleted || changes[0].ID != a {
			t.Fatal(changes)
		}
		g07Parity(t, c, r.Namespace, local)
		eastRows := map[uuid.UUID]string{}
		if changes := g07Drain(t, c, &east, eastRows); len(changes) != 1 || changes[0].Deleted || changes[0].ID != a {
			t.Fatal(changes)
		}
		g07Parity(t, c, east.Namespace, eastRows)
		if store == "postgres" {
			t.Run("truncate", func(t *testing.T) {
				pagingExec(t, c.db, `TRUNCATE loom_t_sqt_thing_view`)
				g07Stale(t, c, r)
				g07Stale(t, c, east)
				g07Stale(t, other, otherReq)
			})
		}
	})
}

func TestWorkflowG07TrackingFailureAndRecovery(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		cfg := g07Config(t, store)
		c := g07Migrate(t, cfg)
		r := g07Enable(t, c, "west")
		r.Cursor = readPaging(t, c, r).Cursor
		var hook string
		if err := c.db.QueryRow(t.Context(), `SELECT 'loom_page_' || scope || '_ins' FROM loom_page_scopes
			WHERE service=$1 AND namespace=$2 AND projection=$3`, c.reg.Service, r.Namespace, r.Projection).Scan(&hook); err != nil {
			t.Fatal(err)
		}
		if store == "postgres" {
			pagingExec(t, c.db, `ALTER TABLE loom_t_sqt_thing_view DISABLE TRIGGER `+quoteIdent(hook))
		} else {
			pagingExec(t, c.db, `DROP TRIGGER `+quoteIdent(hook))
		}
		id := uuid.New()
		g07Write(t, c, c.db, r.Namespace, id, "during tracking failure")
		c = g07Open(t, cfg)
		if p, err := c.ReadProjectionPage(t.Context(), r); err == nil || p.Cursor != "" || len(p.Changes) != 0 {
			t.Fatal(p, err)
		}
		g07Enable(t, c, r.Namespace)
		g07Stale(t, c, r)
		r.Cursor = ""
		local := map[uuid.UUID]string{}
		if changes := g07Drain(t, c, &r, local); len(changes) != 1 || changes[0].ID != id {
			t.Fatal(changes)
		}
		g07Parity(t, c, r.Namespace, local)
		g07Write(t, c, c.db, r.Namespace, id, "after re-enable")
		if changes := g07Drain(t, c, &r, local); len(changes) != 1 || changes[0].ID != id {
			t.Fatal(changes)
		}
		g07Parity(t, c, r.Namespace, local)
		if store == "sqlite" {
			t.Run("secondary_unique_index", func(t *testing.T) {
				// SQLite REPLACE can otherwise remove a different ID without
				// firing its delete trigger. A failed enable keeps the prior epoch.
				pagingExec(t, c.db, `CREATE UNIQUE INDEX g07_unique_name ON loom_t_sqt_thing_view (name)`)
				if err := c.EnableProjectionPaging(t.Context(), r.Projection, r.Namespace); err == nil {
					t.Fatal("accepted a secondary unique index")
				}
				if p, err := c.ReadProjectionPage(t.Context(), r); err == nil || p.Cursor != "" || len(p.Changes) != 0 {
					t.Fatal(p, err)
				}
				pagingExec(t, c.db, `DROP INDEX g07_unique_name`)
				if p := readPaging(t, c, r); len(p.Changes) != 0 || p.Cursor != r.Cursor {
					t.Fatal(p)
				}
			})
		}
	})
}

func BenchmarkWorkflowG07TypedSparse(b *testing.B) {
	stores := []string{"sqlite", "postgres"}
	if os.Getenv("LOOM_TEST_STORE") == "sqlite" {
		stores = []string{"sqlite"}
	}
	for _, store := range stores {
		b.Run(store, func(b *testing.B) {
			c := g07Migrate(b, g07Config(b, store))
			ctx := b.Context()
			tx, err := c.db.Begin(ctx)
			if err != nil {
				b.Fatal(err)
			}
			defer tx.Rollback(ctx)
			var id uuid.UUID
			for i := range MaxPage {
				id = uuid.New()
				g07Write(b, c, tx, "west", id, fmt.Sprintf("Synthetic item %d", i))
			}
			if err := tx.Commit(ctx); err != nil {
				b.Fatal(err)
			}
			r := g07Enable(b, c, "west")
			r.Limit = MaxPage
			r.Cursor = readPaging(b, c, r).Cursor
			g07Write(b, c, c.db, r.Namespace, id, "Changed synthetic item")
			b.Run("full", func(b *testing.B) {
				for b.Loop() {
					rows, err := c.QueryEntities(b.Context(), "ThingView", Query{Namespace: r.Namespace, Limit: MaxPage})
					if err != nil || len(rows) != MaxPage {
						b.Fatal(len(rows), err)
					}
				}
				b.ReportMetric(MaxPage, "rows/op")
			})
			b.Run("incremental", func(b *testing.B) {
				for b.Loop() {
					p, err := c.ReadProjectionPage(b.Context(), r)
					if err != nil || len(p.Changes) != 1 || p.More || p.Changes[0].ID != id {
						b.Fatal(p, err)
					}
				}
				b.ReportMetric(1, "rows/op")
			})
		})
	}
}
