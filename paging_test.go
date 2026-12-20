package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

const putPagingDoc = `INSERT INTO loom_entities(service,namespace,entity_type,id,data)
	VALUES($1,$2,'NoteView',$3,$4) ON CONFLICT(service,namespace,entity_type,id)
	DO UPDATE SET data=excluded.data`

func pagingExec(t testing.TB, q executor, sql string, args ...any) {
	t.Helper()
	if _, err := q.Exec(t.Context(), sql, args...); err != nil {
		t.Fatal(err)
	}
}

func readPaging(t testing.TB, c *Client, r ProjectionPageRequest) ProjectionPage {
	t.Helper()
	p, err := c.ReadProjectionPage(t.Context(), r)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func pagingStores(t *testing.T, body func(*testing.T, *Client)) {
	t.Helper()
	for _, pg := range []bool{false, true} {
		t.Run(map[bool]string{false: "SQLite", true: "Postgres"}[pg], func(t *testing.T) {
			body(t, featureClient(t, pg, onlineRebuildRegistry(false)))
		})
	}
}

func enablePaging(t testing.TB, c *Client, ns string) ProjectionPageRequest {
	t.Helper()
	if err := c.EnableProjectionPaging(t.Context(), "Notes", ns); err != nil {
		t.Fatal(err)
	}
	return ProjectionPageRequest{Projection: "Notes", Namespace: ns, Limit: 1}
}

func TestRoadmapPagingWindows(t *testing.T) {
	pagingStores(t, func(t *testing.T, c *Client) {
		svc := c.reg.Service
		var ids []uuid.UUID
		for range 5 {
			id := uuid.New()
			ids = append(ids, id)
			pagingExec(t, c.db, putPagingDoc, svc, "default", id, `{"n":1}`)
		}
		r := enablePaging(t, c, "default")
		first := readPaging(t, c, r)
		if !first.More || len(first.Changes) != 1 {
			t.Fatal(first)
		}
		seen := map[uuid.UUID]bool{first.Changes[0].ID: true}
		// Move an unread row beyond the window; delete a row already received.
		move := ids[0]
		if seen[move] {
			move = ids[1]
		}
		pagingExec(t, c.db, putPagingDoc, svc, "default", move, `{"n":2}`)
		pagingExec(t, c.db, `DELETE FROM loom_entities WHERE service=$1 AND id=$2`, svc, first.Changes[0].ID)
		r.Cursor = first.Cursor
		prev := first.Changes[0].Revision
		for {
			p := readPaging(t, c, r)
			if len(p.Changes) != 1 {
				t.Fatal(p)
			}
			change := p.Changes[0]
			if seen[change.ID] || change.ID == move || change.Revision <= prev {
				t.Fatal(change)
			}
			seen[change.ID] = true
			prev = change.Revision
			r.Cursor = p.Cursor
			if !p.More {
				break
			}
		}
		if len(seen) != 4 {
			t.Fatal(seen)
		}
		r.Limit = 2
		delta := readPaging(t, c, r)
		if delta.More || len(delta.Changes) != 2 || delta.Changes[0].ID != move || delta.Changes[1].ID != first.Changes[0].ID || !delta.Changes[1].Deleted || delta.Changes[1].Data != nil {
			t.Fatal(delta)
		}
		var doc struct{ N int }
		if json.Unmarshal(delta.Changes[0].Data, &doc) != nil || doc.N != 2 {
			t.Fatal(delta)
		}
		r.Cursor = delta.Cursor
		other := enablePaging(t, c, "other")
		pagingExec(t, c.db, putPagingDoc, svc, "other", move, "{}")
		pagingExec(t, c.db, putPagingDoc, "other-service", "default", move, "{}")
		if p := readPaging(t, c, r); len(p.Changes) != 0 || p.Cursor != r.Cursor {
			t.Fatal(p)
		}
		other.Cursor = r.Cursor
		if _, err := c.ReadProjectionPage(t.Context(), other); !errors.Is(err, ErrStaleProjectionCursor) {
			t.Fatal(err)
		}
		moving := uuid.New()
		pagingExec(t, c.db, putPagingDoc, svc, "default", moving, "{}")
		r.Cursor = readPaging(t, c, r).Cursor
		other.Cursor = ""
		other.Cursor = readPaging(t, c, other).Cursor
		pagingExec(t, c.db, `UPDATE loom_entities SET namespace='other' WHERE id=$1 AND service=$2`, moving, svc)
		depart, arrive := readPaging(t, c, r), readPaging(t, c, other)
		if len(depart.Changes) != 1 || depart.Changes[0].ID != moving || !depart.Changes[0].Deleted || len(arrive.Changes) != 1 || arrive.Changes[0].ID != moving || arrive.Changes[0].Deleted {
			t.Fatal(depart, arrive)
		}
	})
}

func TestRoadmapPagingInvalidation(t *testing.T) {
	pagingStores(t, func(t *testing.T, c *Client) {
		r := enablePaging(t, c, "default")
		for _, action := range []string{"rebuild", "online", "reset", "re-enable"} {
			r.Cursor = readPaging(t, c, r).Cursor
			var err error
			switch action {
			case "rebuild":
				err = c.Rebuild(t.Context(), "Notes")
			case "online":
				err = c.RebuildOnline(t.Context(), "Notes", nil)
			case "reset":
				_, err = c.Reset(t.Context())
			case "re-enable":
				err = c.EnableProjectionPaging(t.Context(), "Notes", "default")
			}
			if err != nil {
				t.Fatal(action, err)
			}
			if _, err := c.ReadProjectionPage(t.Context(), r); !errors.Is(err, ErrStaleProjectionCursor) {
				t.Fatalf("%s: %v", action, err)
			}
			r.Cursor = ""
		}
	})
}

func TestRoadmapPagingConcurrent(t *testing.T) {
	pagingStores(t, func(t *testing.T, c *Client) {
		ctx := t.Context()
		r := enablePaging(t, c, "default")
		r.Cursor = readPaging(t, c, r).Cursor
		// The transaction holding the first revision is deliberately left open
		// while an independent writer attempts to acquire the next revision.
		tx, err := c.db.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(ctx)
		one, two := uuid.New(), uuid.New()
		pagingExec(t, tx, putPagingDoc, c.reg.Service, "default", one, "{}")
		local, err := c.ReadProjectionPage(withTxReader(ctx, c, tx), r)
		if err != nil || len(local.Changes) != 1 || local.Changes[0].ID != one {
			t.Fatal(local, err)
		}
		start := make(chan struct{})
		done := make(chan error, 1)
		go func() {
			close(start)
			_, err := c.db.Exec(ctx, putPagingDoc, c.reg.Service, "default", two, "{}")
			done <- err
		}()
		<-start
		if p := readPaging(t, c, r); len(p.Changes) != 0 || p.Cursor != r.Cursor {
			t.Fatal(p)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		for _, want := range []uuid.UUID{one, two} {
			p := readPaging(t, c, r)
			if len(p.Changes) != 1 || p.Changes[0].ID != want {
				t.Fatal(p)
			}
			r.Cursor = p.Cursor
		}
		tx, err = c.db.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		pagingExec(t, tx, putPagingDoc, c.reg.Service, "default", uuid.New(), "{}")
		if err := tx.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
		if p := readPaging(t, c, r); len(p.Changes) != 0 || p.Cursor != r.Cursor {
			t.Fatal(p)
		}
	})
}

func TestRoadmapPagingCheckpoint(t *testing.T) {
	pagingStores(t, func(t *testing.T, c *Client) {
		r := enablePaging(t, c, "default")
		r.Cursor = readPaging(t, c, r).Cursor
		id := uuid.New()
		appendNotes(t, c, []uuid.UUID{id}, 1, map[string]any{"email": "example"})
		var err error
		r.MinSeq, err = c.Head(t.Context())
		if err != nil || r.MinSeq < 1 {
			t.Fatal(r.MinSeq, err)
		}
		short, cancel := context.WithTimeout(t.Context(), 15*time.Millisecond)
		defer cancel()
		if _, err := c.ReadProjectionPage(short, r); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
		ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
		defer stop()
		if err := c.Start(ctx, 10*time.Millisecond); err != nil {
			t.Fatal(err)
		}
		p, err := c.ReadProjectionPage(ctx, r)
		if err != nil || len(p.Changes) != 1 || p.Changes[0].ID != id {
			t.Fatal(p, err)
		}
	})
}

func TestRoadmapPagingValidation(t *testing.T) {
	c := featureClient(t, false, onlineRebuildRegistry(false))
	ctx := t.Context()
	r := enablePaging(t, c, "default")
	for _, s := range []string{"bad", "v1/" + uuid.NewString() + "/-1/0", "v1/" + uuid.NewString() + "/1/1", strings.Repeat("x", 81)} {
		r.Cursor = s
		if _, err := c.ReadProjectionPage(ctx, r); err == nil {
			t.Fatal(s)
		}
	}
	r.Cursor = ""
	for _, limit := range []int{-1, MaxPage + 1} {
		r.Limit = limit
		if _, err := c.ReadProjectionPage(ctx, r); err == nil {
			t.Fatal(limit)
		}
	}
	r.Limit = MaxPage
	if p := readPaging(t, c, r); p.More || len(p.Changes) != 0 {
		t.Fatal(p)
	}
	if err := c.EnableProjectionPaging(ctx, "missing", "default"); err == nil {
		t.Fatal("accepted missing projection")
	}
	if err := c.EnableProjectionPaging(ctx, "Notes", ""); err == nil {
		t.Fatal("accepted empty namespace")
	}
	c.reg.Projections[0].PII = []string{"email"}
	if err := c.EnableProjectionPaging(ctx, "Notes", "private"); err == nil {
		t.Fatal("accepted private projection")
	}
}

func TestRoadmapPagingTriggerValidation(t *testing.T) {
	pagingStores(t, func(t *testing.T, c *Client) {
		r := enablePaging(t, c, "default")
		ctx := t.Context()
		readPaging(t, c, r)
		var trigger string
		if c.pool == nil {
			if err := c.db.QueryRow(ctx, `SELECT name FROM sqlite_schema WHERE type='trigger' AND name LIKE 'loom_page_%'`).Scan(&trigger); err != nil {
				t.Fatal(err)
			}
			pagingExec(t, c.db, "DROP TRIGGER "+quoteIdent(trigger))
		} else {
			if err := c.db.QueryRow(ctx, `SELECT 'loom_page_' || scope || '_ins' FROM loom_page_scopes WHERE service=$1 AND namespace=$2 AND projection=$3`, c.reg.Service, r.Namespace, r.Projection).Scan(&trigger); err != nil {
				t.Fatal(err)
			}
			pagingExec(t, c.db, "ALTER TABLE loom_entities DISABLE TRIGGER "+quoteIdent(trigger))
		}
		if _, err := c.ReadProjectionPage(ctx, r); err == nil {
			t.Fatal("read despite missing or disabled trigger")
		}
	})
}

func TestRoadmapPagingRegistryChanges(t *testing.T) {
	pagingStores(t, func(t *testing.T, c *Client) {
		r := enablePaging(t, c, "default")
		id := uuid.New()
		pagingExec(t, c.db, putPagingDoc, c.reg.Service, "default", id, `{"value":1}`)
		if p := readPaging(t, c, r); len(p.Changes) != 1 || p.Changes[0].ID != id {
			t.Fatal(p)
		}
		for _, tc := range []struct {
			name   string
			change func(*Registry)
		}{
			{"projectionPII", func(r *Registry) { r.Projections[0].PII = []string{"value"} }},
			{"readRole", func(r *Registry) { r.Projections[0].EntityReadRoles = []string{"staff"} }},
			{"readAllow", func(r *Registry) { r.Projections[0].EntityReadAllow = []Rule{{}} }},
			{"fieldRule", func(r *Registry) { r.Projections[0].EntityFieldAllow = map[string][]Rule{"value": {{}}} }},
			{"eventPII", func(r *Registry) { r.Events[0].PII = []string{"value"} }},
			{"remapped", func(r *Registry) { r.Projections[0].Entity = "NewView" }},
			{"undeclared", func(r *Registry) { r.Projections = nil }},
		} {
			t.Run(tc.name, func(t *testing.T) {
				old := c.reg
				c.reg = onlineRebuildRegistry(false)
				defer func() { c.reg = old }()
				tc.change(c.reg)
				if tc.name != "undeclared" {
					if p, err := c.ReadTrustedProjectionPage(t.Context(), r); err == nil || len(p.Changes) != 0 || p.Cursor != "" {
						t.Fatal("trusted read ignored declared model", err)
					}
				}
				if p, err := c.ReadProjectionPage(t.Context(), r); err == nil || len(p.Changes) != 0 || p.Cursor != "" {
					t.Fatalf("read after registry change returned %d changes, cursor %q, err %v", len(p.Changes), p.Cursor, err)
				}
			})
		}
	})
}

func BenchmarkPagingSparse(b *testing.B) {
	cfg := plainCacheConfig(b)
	cfg.Cache = CacheConfig{}
	c := cacheClient(b, cfg)
	ctx := b.Context()
	tx, err := c.db.Begin(ctx)
	if err != nil {
		b.Fatal(err)
	}
	var id uuid.UUID
	for i := range 500 {
		id = uuid.New()
		pagingExec(b, tx, putPagingDoc, c.reg.Service, "default", id, fmt.Sprintf(`{"index":%d,"label":"example document"}`, i))
	}
	if err := tx.Commit(ctx); err != nil {
		b.Fatal(err)
	}
	r := enablePaging(b, c, "default")
	r.Limit = MaxPage
	r.Cursor = readPaging(b, c, r).Cursor
	pagingExec(b, c.db, putPagingDoc, c.reg.Service, "default", id, `{"index":501}`)
	for _, full := range []bool{true, false} {
		b.Run(map[bool]string{true: "full", false: "incremental"}[full], func(b *testing.B) {
			b.ReportAllocs()
			var count, bytes int64
			for b.Loop() {
				if full {
					rows, err := c.QueryEntities(ctx, "NoteView", Query{Namespace: "default", Limit: MaxPage})
					if err != nil || len(rows) != 500 {
						b.Fatal(len(rows), err)
					}
					count += int64(len(rows))
					for _, row := range rows {
						bytes += int64(len(row.Data))
					}
				} else {
					p := readPaging(b, c, r)
					if len(p.Changes) != 1 || p.Changes[0].ID != id {
						b.Fatal(p)
					}
					count += int64(len(p.Changes))
					bytes += int64(len(p.Changes[0].Data))
				}
			}
			b.ReportMetric(float64(count)/float64(b.N), "rows/op")
			b.ReportMetric(float64(bytes)/float64(b.N), "payload-bytes/op")
		})
	}
}

// The baseline is empty. Each set-based statement writes all rows before one
// commit, and every page boundary falls inside that batch.
func TestRoadmapPagingBatched(t *testing.T) {
	pagingStores(t, func(t *testing.T, c *Client) {
		ns := "west'$9::uuid"
		r := enablePaging(t, c, ns)
		before := readPaging(t, c, r).Cursor
		ids := make([]uuid.UUID, 17)
		var values []string
		args := []any{c.reg.Service, ns}
		for i := range ids {
			ids[i] = uuid.New()
			values = append(values, fmt.Sprintf("($1,$2,'NoteView',$%d,'{}')", i+3))
			args = append(args, ids[i])
		}
		pagingExec(t, c.db, `INSERT INTO loom_entities(service,namespace,entity_type,id,data) VALUES `+strings.Join(values, ","), args...)
		r.Limit = 4
		r.Cursor = before
		for _, deleted := range []bool{false, true} {
			if deleted {
				pagingExec(t, c.db, `DELETE FROM loom_entities WHERE service=$1 AND namespace=$2`, c.reg.Service, ns)
			}
			seen := map[uuid.UUID]bool{}
			for i := 0; i < 5; i++ {
				p := readPaging(t, c, r)
				if p.More != (i < 4) || len(p.Changes) != min(r.Limit, 17-len(seen)) {
					t.Fatal(i, p)
				}
				for _, change := range p.Changes {
					if change.Deleted != deleted || seen[change.ID] {
						t.Fatal(change)
					}
					seen[change.ID] = true
				}
				r.Cursor = p.Cursor
			}
			for _, id := range ids {
				if !seen[id] {
					t.Fatal("missed", id)
				}
			}
		}
	})
}

// Wait for PostgreSQL itself to confirm the competing write is waiting on
// the first transaction. A sequence allocated outside the commit lock lets
// the second write finish, exposing a cursor past the first writer's row.
func TestRoadmapPagingCommitOrderPostgres(t *testing.T) {
	c := featureClient(t, true, onlineRebuildRegistry(false))
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	r := enablePaging(t, c, "default")
	r.Cursor = readPaging(t, c, r).Cursor
	first, err := c.db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Rollback(ctx)
	second, err := c.db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Rollback(ctx)
	var pid int
	if err := second.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pid); err != nil {
		t.Fatal(err)
	}
	one, two := uuid.New(), uuid.New()
	pagingExec(t, first, putPagingDoc, c.reg.Service, "default", one, "{}")
	done := make(chan error, 1)
	finished := make(chan struct{})
	defer func() { _ = first.Rollback(ctx); <-finished }()
	go func() {
		defer close(finished)
		_, err := second.Exec(ctx, putPagingDoc, c.reg.Service, "default", two, "{}")
		if err == nil {
			err = second.Commit(ctx)
		}
		done <- err
	}()
	for {
		var waiting bool
		if err := c.db.QueryRow(ctx, "SELECT cardinality(pg_blocking_pids($1))>0", pid).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting {
			break
		}
		select {
		case err := <-done:
			t.Fatalf("second transaction completed before first commit: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(5 * time.Millisecond):
		}
	}
	if p := readPaging(t, c, r); len(p.Changes) != 0 || p.Cursor != r.Cursor {
		t.Fatal(p)
	}
	if err := first.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	for _, id := range []uuid.UUID{one, two} {
		p := readPaging(t, c, r)
		if len(p.Changes) != 1 || p.Changes[0].ID != id {
			t.Fatal(p)
		}
		r.Cursor = p.Cursor
	}
}

func TestRoadmapPagingServiceScopes(t *testing.T) {
	pagingStores(t, func(t *testing.T, c *Client) {
		reg := onlineRebuildRegistry(false)
		reg.Service = "second"
		cfg := Config{Registry: reg, DB: c.pool, SQLitePath: c.sqlitePath, Generation: -1}
		other, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if other.pool == nil {
			t.Cleanup(func() { other.db.(*sqliteStorage).db.Close() })
		}
		left, right := enablePaging(t, c, "west"), enablePaging(t, other, "west")
		id := uuid.New()
		pagingExec(t, c.db, putPagingDoc, c.reg.Service, "west", id, `{"service":1}`)
		pagingExec(t, other.db, putPagingDoc, reg.Service, "west", id, `{"service":2}`)
		for i, scope := range []struct {
			client *Client
			req    ProjectionPageRequest
		}{{c, left}, {other, right}} {
			p := readPaging(t, scope.client, scope.req)
			var doc struct{ Service int }
			if len(p.Changes) != 1 || json.Unmarshal(p.Changes[0].Data, &doc) != nil || doc.Service != i+1 {
				t.Fatal(p)
			}
			if i == 0 {
				left.Cursor = p.Cursor
			} else {
				right.Cursor = p.Cursor
			}
		}
		if _, err := other.ReadProjectionPage(t.Context(), left); !errors.Is(err, ErrStaleProjectionCursor) {
			t.Fatal(err)
		}
		if err := c.Rebuild(t.Context(), "Notes"); err != nil {
			t.Fatal(err)
		}
		if p := readPaging(t, other, right); p.Cursor != right.Cursor || len(p.Changes) != 0 {
			t.Fatal(p)
		}
	})
}

// Each worker repeatedly commits a document upsert to its own key in the same scope.
func BenchmarkPagingWrites(b *testing.B) {
	for _, pg := range []bool{false, true} {
		b.Run(map[bool]string{false: "SQLite", true: "Postgres"}[pg], func(b *testing.B) {
			for _, tracked := range []bool{false, true} {
				b.Run(map[bool]string{false: "disabled", true: "enabled"}[tracked], func(b *testing.B) {
					cfg := plainCacheConfig(b)
					cfg.Cache = CacheConfig{}
					if pg {
						cfg.DB = checkpointPG(b, nil)
						cfg.SQLitePath = ""
					}
					c := cacheClient(b, cfg)
					if tracked {
						enablePaging(b, c, "default")
					}
					ctx := b.Context()
					b.ReportAllocs()
					b.ResetTimer()
					b.RunParallel(func(pb *testing.PB) {
						id := uuid.New()
						payloads := [2]string{`{"count":0}`, `{"count":1}`}
						for i := 0; pb.Next(); i++ {
							if _, err := c.db.Exec(ctx, putPagingDoc, c.reg.Service, "default", id, payloads[i%2]); err != nil {
								b.Error(err)
								return
							}
						}
					})
					b.StopTimer()
					b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "commits/s")
					if tracked {
						var revision int64
						if err := c.db.QueryRow(ctx, `SELECT revision FROM loom_page_scopes WHERE service=$1 AND namespace='default' AND projection='Notes'`, c.reg.Service).Scan(&revision); err != nil || revision != int64(b.N) {
							b.Fatalf("expected %d committed revisions, got %d: %v", b.N, revision, err)
						}
					}
				})
			}
		})
	}
}
