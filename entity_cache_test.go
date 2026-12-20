package loom

import (
	"context"
	"fmt"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestRoadmapEntityOtherWriter(t *testing.T) {
	entityStores(t, func(t *testing.T, cfg Config) {
		reader := cacheClient(t, cfg)
		cfg.Cache = CacheConfig{}
		writer := cacheClient(t, cfg)
		ctx := t.Context()
		id := uuid.New()
		put := func(ns, value string) {
			t.Helper()
			_, err := writer.db.Exec(ctx, `INSERT INTO loom_entities(service,namespace,entity_type,id,data) VALUES($1,$2,'NoteView',$3,$4) ON CONFLICT(service,namespace,entity_type,id) DO UPDATE SET data=excluded.data`, cfg.Registry.Service, ns, id, value)
			if err != nil {
				t.Fatal(err)
			}
		}
		check := func(ns, want string) {
			t.Helper()
			s, e := reader.Entity(ctx, "NoteView", ns, id)
			if e != nil || s == nil || s.(*onlineNoteState).Email != want {
				t.Fatalf("single %s: %+v %v", ns, s, e)
			}
			s.(*onlineNoteState).Email = "caller"
			states, e := reader.Entities(ctx, "NoteView", ns, []uuid.UUID{id, id, uuid.New()})
			if e != nil || len(states) != 1 || states[id].(*onlineNoteState).Email != want {
				t.Fatalf("batch %s: %+v %v", ns, states, e)
			}
		}
		put("a", `{"email":"first"}`)
		put("b", `{"email":"other"}`)
		check("a", "first")
		check("b", "other")
		if reader.CacheStats().Entities.Hits == 0 {
			t.Fatal("no warm reads")
		}
		put("a", `{"email":"second"}`)
		check("a", "second")
		if _, err := writer.db.Exec(ctx, `DELETE FROM loom_entities WHERE service=$1 AND namespace='a'`, cfg.Registry.Service); err != nil {
			t.Fatal(err)
		}
		if s, e := reader.Entity(ctx, "NoteView", "a", id); s != nil || e != nil {
			t.Fatal(s, e)
		}
		put("a", `{"email":"new"}`)
		check("a", "new")
	})
}

// Count statements through the actual storage interface during the timed run.
type entityBenchStorage struct {
	Storage
	queries, probes int
}

func (s *entityBenchStorage) QueryRow(ctx context.Context, q string, args ...any) ScanRow {
	s.queries++
	if strings.Contains(q, "FROM loom_entity_revisions") {
		s.probes++
	}
	return s.Storage.QueryRow(ctx, q, args...)
}

func (s *entityBenchStorage) Query(ctx context.Context, q string, args ...any) (Rows, error) {
	s.queries++
	return s.Storage.Query(ctx, q, args...)
}

func BenchmarkEntityReuse(b *testing.B) {
	for _, store := range []string{"sqlite", "postgres"} {
		b.Run(store, func(b *testing.B) {
			base := plainCacheConfig(b)
			base.Registry = sqtRegistry(sqtColumns)
			if store == "postgres" {
				if os.Getenv("LOOM_TEST_PG") == "" {
					b.Skip("LOOM_TEST_PG unset")
				}
				base.DB = checkpointPG(b, nil)
				base.SQLitePath = ""
			}
			for _, workload := range []string{"hot-single", "hot-batch", "cold", "absent"} {
				for _, enabled := range []bool{false, true} {
					b.Run(fmt.Sprintf("%s/enabled=%t", workload, enabled), func(b *testing.B) {
						benchmarkEntityReads(b, base, workload, enabled)
					})
				}
			}
		})
	}
}

func benchmarkEntityReads(b *testing.B, cfg Config, workload string, enabled bool) {
	cfg.Cache = CacheConfig{}
	if enabled {
		cfg.Cache.Entities = []string{"ThingView"}
		if workload == "cold" {
			// Alternate two documents that fit individually but not together.
			cfg.Cache.MaxBytes = 2048
		}
	}
	c := cacheClient(b, cfg)
	ctx := b.Context()
	n := 1
	if workload == "hot-batch" {
		n = 32
	} else if workload == "cold" {
		n = 2
	}
	ids := make([]uuid.UUID, n)
	for i := range ids {
		ids[i] = uuid.New()
		if workload != "absent" {
			_, err := c.db.Exec(ctx, `INSERT INTO loom_t_sqt_thing_view(service,namespace,id,name,n,done,tags) VALUES($1,'ns',$2,$3,$4,true,$5)`, cfg.Registry.Service, ids[i], strings.Repeat("description ", 100), i, `["red","green","blue"]`)
			if err != nil {
				b.Fatal(err)
			}
		}
	}
	read := func(i int) {
		if workload == "hot-batch" {
			m, err := c.Entities(ctx, "ThingView", "ns", ids)
			if err != nil || len(m) != n {
				b.Fatal(len(m), err)
			}
		} else {
			state, err := c.Entity(ctx, "ThingView", "ns", ids[i%n])
			if err != nil || (state == nil) != (workload == "absent") {
				b.Fatal(state, err)
			}
		}
	}
	read(n - 1)
	orig := c.db
	traced := &entityBenchStorage{Storage: orig}
	c.db = traced
	defer func() { c.db = orig }()
	before := c.CacheStats().Entities
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		read(i)
	}
	b.StopTimer()
	b.ReportMetric(float64(traced.queries-traced.probes)/float64(b.N), "data-queries/op")
	b.ReportMetric(float64(traced.probes)/float64(b.N), "revision-queries/op")
	b.ReportMetric(float64(c.CacheStats().Entities.Hits-before.Hits)/float64(b.N), "row-hits/op")
}

func TestRoadmapEntityLifecycle(t *testing.T) {
	entityStores(t, func(t *testing.T, cfg Config) {
		reader := cacheClient(t, cfg)
		cfg.Cache = CacheConfig{}
		writer := cacheClient(t, cfg)
		ctx := t.Context()
		id := uuid.New()
		check := func(n int, email string) {
			t.Helper()
			if count, got := noteCount(t, reader, id); count != n || got != email {
				t.Fatalf("got (%d,%q), want (%d,%q)", count, got, n, email)
			}
		}
		appendNotes(t, writer, []uuid.UUID{id}, 1, map[string]any{"email": "one"})
		sqtCatchUp(t, ctx, writer)
		check(1, "one")
		check(1, "one")
		if err := writer.Shred(ctx, "default", id); err != nil {
			t.Fatal(err)
		}
		before := reader.CacheStats().Entities
		check(1, "one") // public row survives erasure, the retained revision does not
		if reader.CacheStats().Entities.Hits != before.Hits {
			t.Fatal("pre-shred revision reused")
		}
		appendNotes(t, writer, []uuid.UUID{id}, 1, map[string]any{"email": "two"})
		if err := writer.RebuildOnline(ctx, "Notes", &RebuildOnlineOptions{BatchSize: 1, Progress: func(p RebuildProgress) {
			if p.Phase == RebuildSwitching {
				check(1, "one")
			}
		}}); err != nil {
			t.Fatal(err)
		}
		check(2, "two")
		before = reader.CacheStats().Entities
		check(2, "two")
		if reader.CacheStats().Entities.Hits != before.Hits+1 {
			t.Fatal("reuse did not resume after online rebuild")
		}
		if err := writer.Rebuild(ctx, "Notes"); err != nil {
			t.Fatal(err)
		}
		check(-1, "")
		sqtCatchUp(t, ctx, writer)
		check(2, "two")
		if _, err := writer.Reset(ctx); err != nil {
			t.Fatal(err)
		}
		check(-1, "")
		appendNotes(t, writer, []uuid.UUID{id}, 1, map[string]any{"email": "reset"})
		if err := writer.RebuildOnline(ctx, "Notes", nil); err != nil {
			t.Fatal(err)
		}
		check(1, "reset")
	})
}
func entityStores(t *testing.T, f func(*testing.T, Config)) {
	t.Helper()
	for _, store := range []string{"sqlite", "postgres"} {
		t.Run(store, func(t *testing.T) {
			cfg := plainCacheConfig(t)
			cfg.Cache = CacheConfig{Entities: []string{"NoteView"}}
			if store == "postgres" {
				if os.Getenv("LOOM_TEST_PG") == "" {
					t.Skip("LOOM_TEST_PG unset")
				}
				cfg.DB = checkpointPG(t, nil)
				cfg.SQLitePath = ""
			}
			f(t, cfg)
		})
	}
}

func TestRoadmapEntityEligibility(t *testing.T) {
	for _, kind := range []string{"unknown", "pii", "sensitive-input", "role", "model-rule", "field-rule", "ambiguous", "unknown-input"} {
		t.Run(kind, func(t *testing.T) {
			cfg := plainCacheConfig(t)
			cfg.Cache = CacheConfig{Entities: []string{"NoteView"}}
			p := cfg.Registry.Projections[0]
			switch kind {
			case "unknown":
				cfg.Cache.Entities = []string{"Notes"}
			case "pii":
				p.PII = []string{"email"}
			case "sensitive-input":
				cfg.Registry.Events[0].PII = []string{"email"}
			case "role":
				p.EntityReadRoles = []string{"admin"}
			case "model-rule":
				p.EntityReadAllow = []Rule{{Caller: map[string]string{"staff": "true"}}}
			case "field-rule":
				p.EntityFieldAllow = map[string][]Rule{"email": {{Own: map[string]string{"id": "subject"}}}}
			case "ambiguous":
				cfg.Registry.Projections = append(cfg.Registry.Projections, p)
			case "unknown-input":
				p.Events = []string{"undeclared"}
			}
			if _, err := New(cfg); err == nil || !strings.Contains(err.Error(), "cache") {
				t.Fatalf("expected cache selection error, got %v", err)
			}
		})
	}
}

func TestRoadmapEntityTypedConcurrency(t *testing.T) {
	entityStores(t, func(t *testing.T, cfg Config) {
		cfg.Registry = sqtRegistry(sqtColumns)
		cfg.Cache.Entities = []string{"ThingView"}
		reader := cacheClient(t, cfg)
		cfg.Cache = CacheConfig{}
		writer := cacheClient(t, cfg)
		ctx := t.Context()
		ids := []uuid.UUID{uuid.New(), uuid.New()}
		for _, id := range ids {
			if _, err := writer.db.Exec(ctx, `INSERT INTO loom_t_sqt_thing_view(service,namespace,id,n,tags) VALUES($1,'ns',$2,0,'["public"]')`, cfg.Registry.Service, id); err != nil {
				t.Fatal(err)
			}
		}
		check := func() error {
			m, err := reader.Entities(ctx, "ThingView", "ns", ids)
			if err != nil {
				return err
			}
			if len(m) != 2 {
				return fmt.Errorf("got %d rows", len(m))
			}
			a, b := m[ids[0]].(*sqtState), m[ids[1]].(*sqtState)
			if a.N != b.N || len(a.Tags) != 1 || a.Tags[0] != "public" {
				return fmt.Errorf("inconsistent batch %+v %+v", a, b)
			}
			a.Tags[0] = "caller"
			return nil
		}
		if err := check(); err != nil {
			t.Fatal(err)
		}
		phaseHits := reader.CacheStats().Entities.Hits
		var wg sync.WaitGroup
		for range 4 {
			wg.Go(func() {
				for range 40 {
					if err := check(); err != nil {
						t.Error(err)
						return
					}
				}
			})
		}
		for i := 1; i <= 20; i++ {
			if _, err := writer.db.Exec(ctx, `UPDATE loom_t_sqt_thing_view SET n=$1 WHERE service=$2`, i, cfg.Registry.Service); err != nil {
				t.Error(err)
				break
			}
		}
		wg.Wait()
		if reader.CacheStats().Entities.Hits == phaseHits {
			t.Fatal("no reused rows in concurrent reads")
		}
		state, err := reader.Entity(ctx, "ThingView", "ns", ids[0])
		if err != nil || state == nil || state.(*sqtState).N != 20 || state.(*sqtState).Tags[0] != "public" {
			t.Fatal(state, err)
		}
		// Uncommitted writes are visible to the injected transaction reader only.
		tx, err := writer.db.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(ctx)
		if _, err := tx.Exec(ctx, `UPDATE loom_t_sqt_thing_view SET n=99 WHERE service=$1`, cfg.Registry.Service); err != nil {
			t.Fatal(err)
		}
		before := reader.CacheStats().Entities
		unitCtx := withTxReader(ctx, reader, tx)
		txn, err := GetEntity(unitCtx, "ThingView", "ns", ids[0])
		if err != nil || txn.(*sqtState).N != 99 {
			t.Fatal(txn, err)
		}
		// The explicit Client APIs retain their pool-read semantics.
		public, err := reader.Entities(unitCtx, "ThingView", "ns", ids)
		if err != nil || len(public) != 2 || public[ids[0]].(*sqtState).N != 20 || reader.CacheStats().Entities != before {
			t.Fatalf("explicit pool read inside unit: %v, %v", public, err)
		}
		state, err = reader.Entity(ctx, "ThingView", "ns", ids[0])
		if err != nil || state.(*sqtState).N != 20 {
			t.Fatal(state, err)
		}
		if err := tx.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
		if cfg.DB != nil {
			// Even the table owner can enable RLS after a public read warmed this
			// client. The uncached client is the oracle for the session's policy.
			if _, err := writer.db.Exec(ctx, `ALTER TABLE loom_t_sqt_thing_view ENABLE ROW LEVEL SECURITY`); err != nil {
				t.Fatal(err)
			}
			before := reader.CacheStats().Entities
			want, err := writer.Entity(ctx, "ThingView", "ns", ids[0])
			if err != nil {
				t.Fatal(err)
			}
			got, err := reader.Entity(ctx, "ThingView", "ns", ids[0])
			if err != nil || !reflect.DeepEqual(got, want) || reader.CacheStats().Entities != before {
				t.Fatalf("RLS read: got %v want %v err %v", got, want, err)
			}
		}
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		if got, err := reader.Entity(canceled, "ThingView", "ns", ids[0]); got != nil || err == nil {
			t.Fatalf("failed probe returned %v %v", got, err)
		}
	})
}

func TestRoadmapEntityBounds(t *testing.T) {
	for _, kind := range []string{"budget", "ttl", "disabled"} {
		t.Run(kind, func(t *testing.T) {
			cfg := plainCacheConfig(t)
			cfg.Cache = CacheConfig{Entities: []string{"NoteView"}, MaxBytes: 1}
			if kind == "ttl" {
				cfg.Cache.MaxBytes = 1024
				cfg.Cache.TTL = time.Nanosecond
			}
			if kind == "disabled" {
				cfg.Cache = CacheConfig{}
			}
			c := cacheClient(t, cfg)
			ctx := t.Context()
			id := uuid.New()
			if _, err := c.db.Exec(ctx, `INSERT INTO loom_entities(service,namespace,entity_type,id,data) VALUES($1,'ns','NoteView',$2,'{"email":"ok"}')`, cfg.Registry.Service, id); err != nil {
				t.Fatal(err)
			}
			for range 2 {
				state, err := c.Entity(ctx, "NoteView", "ns", id)
				if err != nil || state.(*onlineNoteState).Email != "ok" {
					t.Fatal(state, err)
				}
			}
			stats := c.CacheStats().Entities
			switch kind {
			case "budget":
				if stats.Bytes != 0 || stats.Misses != 2 {
					t.Fatal(stats)
				}
			case "ttl":
				if stats.Hits != 0 || stats.Evictions == 0 {
					t.Fatal(stats)
				}
			case "disabled":
				if stats != (ArchiveCacheStats{}) {
					t.Fatal(stats)
				}
				var n int
				if err := c.db.QueryRow(ctx, `SELECT count(*) FROM sqlite_schema WHERE name='loom_entity_revisions' OR name LIKE 'loom_rev_%'`).Scan(&n); err != nil || n != 0 {
					t.Fatal(n, err)
				}
			}
		})
	}
}

// Interleave a committed write between the probe and a partial batch's
// payload query. The two row values always agree in every committed snapshot.
type entityInterleave struct {
	Storage
	beforeRead func()
}

func (s *entityInterleave) Query(ctx context.Context, q string, args ...any) (Rows, error) {
	if s.beforeRead != nil {
		f := s.beforeRead
		s.beforeRead = nil
		f()
	}
	return s.Storage.Query(ctx, q, args...)
}
func TestRoadmapEntityPartialBatch(t *testing.T) {
	entityStores(t, func(t *testing.T, cfg Config) {
		reader := cacheClient(t, cfg)
		cfg.Cache = CacheConfig{}
		writer := cacheClient(t, cfg)
		ctx := t.Context()
		ids := []uuid.UUID{uuid.New(), uuid.New()}
		for _, id := range ids {
			if _, err := writer.db.Exec(ctx, `INSERT INTO loom_entities(service,namespace,entity_type,id,data) VALUES($1,'ns','NoteView',$2,'{"count":1}')`, cfg.Registry.Service, id); err != nil {
				t.Fatal(err)
			}
		}
		if s, err := reader.Entity(ctx, "NoteView", "ns", ids[0]); err != nil || s.(*onlineNoteState).Count != 1 {
			t.Fatal(s, err)
		}
		orig := reader.db
		reader.db = &entityInterleave{Storage: orig, beforeRead: func() {
			if _, err := writer.db.Exec(ctx, `UPDATE loom_entities SET data='{"count":2}' WHERE service=$1`, cfg.Registry.Service); err != nil {
				t.Fatal(err)
			}
		}}
		defer func() { reader.db = orig }()
		for range 2 {
			states, err := reader.Entities(ctx, "NoteView", "ns", ids)
			if err != nil || len(states) != len(ids) {
				t.Fatal(states, err)
			}
			for _, id := range ids {
				if n := states[id].(*onlineNoteState).Count; n != 2 {
					t.Fatalf("torn batch: got count %d", n)
				}
			}
		}
	})
}

func TestRoadmapEntityReplacedTable(t *testing.T) {
	entityStores(t, func(t *testing.T, cfg Config) {
		cfg.Registry = sqtRegistry(sqtColumns)
		cfg.Cache.Entities = []string{"ThingView"}
		c := cacheClient(t, cfg)
		ctx := t.Context()
		id := uuid.New()
		if _, err := c.db.Exec(ctx, `INSERT INTO loom_t_sqt_thing_view(service,namespace,id,n) VALUES($1,'ns',$2,9)`, cfg.Registry.Service, id); err != nil {
			t.Fatal(err)
		}
		if s, err := c.Entity(ctx, "ThingView", "ns", id); err != nil || s.(*sqtState).N != 9 {
			t.Fatal(s, err)
		}
		if _, err := c.db.Exec(ctx, `ALTER TABLE loom_t_sqt_thing_view RENAME TO previous_thing_view`); err != nil {
			t.Fatal(err)
		}
		if state, err := c.Entity(ctx, "ThingView", "ns", id); err == nil || state != nil {
			t.Fatalf("missing projection table returned %v, %v", state, err)
		}
		if _, err := c.db.Exec(ctx, `CREATE TABLE loom_t_sqt_thing_view AS SELECT * FROM previous_thing_view WHERE false`); err != nil {
			t.Fatal(err)
		}
		if s, err := c.Entity(ctx, "ThingView", "ns", id); err != nil || s != nil {
			t.Fatalf("replacement table should be empty, got %+v, %v", s, err)
		}
	})
}

func TestRoadmapEntityBatchBoundary(t *testing.T) {
	entityStores(t, func(t *testing.T, cfg Config) {
		c := cacheClient(t, cfg)
		ctx := t.Context()
		ids := make([]uuid.UUID, 513)
		for i := range ids {
			ids[i] = uuid.New()
		}
		for _, i := range []int{0, 512} {
			if _, err := c.db.Exec(ctx, `INSERT INTO loom_entities(service,namespace,entity_type,id,data) VALUES($1,'ns','NoteView',$2,'{"count":7}')`, c.reg.Service, ids[i]); err != nil {
				t.Fatal(err)
			}
		}
		for range 2 {
			states, err := c.Entities(ctx, "NoteView", "ns", append(ids, ids[0]))
			if err != nil || len(states) != 2 {
				t.Fatal(len(states), err)
			}
			for _, i := range []int{0, 512} {
				if s := states[ids[i]]; s == nil || s.(*onlineNoteState).Count != 7 {
					t.Fatal(i, s)
				}
			}
		}
		if states, err := c.Entities(ctx, "NoteView", "ns", nil); err != nil || len(states) != 0 {
			t.Fatal(states, err)
		}
	})
}

func TestRoadmapEntityMissingRevisionMetadata(t *testing.T) {
	entityStores(t, func(t *testing.T, cfg Config) {
		c := cacheClient(t, cfg)
		ctx := t.Context()
		id := uuid.New()
		if _, err := c.db.Exec(ctx, `INSERT INTO loom_entities(service,namespace,entity_type,id,data) VALUES($1,'ns','NoteView',$2,'{"count":1}')`, cfg.Registry.Service, id); err != nil {
			t.Fatal(err)
		}
		if _, err := c.Entity(ctx, "NoteView", "ns", id); err != nil {
			t.Fatal(err)
		}
		if _, err := c.db.Exec(ctx, `ALTER TABLE loom_entity_revisions RENAME TO unavailable_revisions`); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			states, err := c.Entities(ctx, "NoteView", "ns", []uuid.UUID{id})
			if err != nil || len(states) != 1 || states[id].(*onlineNoteState).Count != 1 {
				t.Fatalf("metadata unavailable: %v, %v", states, err)
			}
		}
	})
}

// Hold both transactions open while they write disjoint entity IDs in
// opposite projection order. A single metadata row per projection blocks
// the third write even though the base rows are independent.
func TestRoadmapEntityIndependentWriters(t *testing.T) {
	if os.Getenv("LOOM_TEST_PG") == "" {
		t.Skip("LOOM_TEST_PG unset")
	}
	cfg := plainCacheConfig(t)
	cfg.DB, cfg.SQLitePath = checkpointPG(t, nil), ""
	other := *cfg.Registry.Projections[0]
	other.Name, other.Entity = "OtherNotes", "OtherView"
	cfg.Registry.Projections = append(cfg.Registry.Projections, &other)
	cfg.Cache = CacheConfig{Entities: []string{"NoteView", "OtherView"}}
	c := cacheClient(t, cfg)
	ctx := t.Context()
	txA, err := c.db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer txA.Rollback(ctx)
	txB, err := c.db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer txB.Rollback(ctx)
	for _, tx := range []Tx{txA, txB} {
		if _, err := tx.Exec(ctx, "SET LOCAL lock_timeout='2s'"); err != nil {
			t.Fatal(err)
		}
	}
	// A pooled backend can still count unflushed migration inserts in
	// pg_stat_xact_user_tables. Compare each transaction to its own baseline.
	changes := func(tx Tx) int {
		t.Helper()
		var n int
		if err := tx.QueryRow(ctx, `SELECT n_tup_ins+n_tup_upd FROM pg_stat_xact_user_tables
			WHERE relid='loom_entity_revisions'::regclass`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	baseline := []int{changes(txA), changes(txB)}
	idA, idB := uuid.New(), uuid.New()
	write := func(tx Tx, entity string, id uuid.UUID) {
		t.Helper()
		_, err := tx.Exec(ctx, `INSERT INTO loom_entities(service,namespace,entity_type,id,data)
			VALUES($1,'a',$2,$3,'{"count":1}'),($1,'b',$2,$3,'{"count":1}')`, cfg.Registry.Service, entity, id)
		if err != nil {
			t.Fatal(err)
		}
	}
	write(txA, "NoteView", idA)
	write(txB, "OtherView", idB)
	write(txA, "OtherView", idA)
	write(txB, "NoteView", idB)
	for i, tx := range []Tx{txA, txB} {
		if delta := changes(tx) - baseline[i]; delta != 2 {
			t.Fatalf("two multi-row statements changed %d revision rows", delta)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			for _, entity := range cfg.Cache.Entities {
				rows, err := c.Entities(ctx, entity, "b", []uuid.UUID{idA, idB})
				if err != nil || len(rows) != 1 || rows[idA] == nil {
					t.Fatal(rows, err)
				}
			}
		}
	}
	for _, entity := range cfg.Cache.Entities {
		for range 2 {
			rows, err := c.Entities(ctx, entity, "b", []uuid.UUID{idA, idB})
			if err != nil || len(rows) != 2 {
				t.Fatal(rows, err)
			}
		}
	}
	if c.CacheStats().Entities.Hits != 4 {
		t.Fatal(c.CacheStats().Entities)
	}
}

func TestRoadmapEntityNonOptInDDL(t *testing.T) {
	entityStores(t, func(t *testing.T, cfg Config) {
		cfg.Cache.Entities = []string{"ThingView"}
		cfg.Registry = sqtRegistry(sqtColumns[:len(sqtColumns)-1])
		c := cacheClient(t, cfg)
		ctx := t.Context()
		id := uuid.New()
		if _, err := c.db.Exec(ctx, `INSERT INTO loom_t_sqt_thing_view(service,namespace,id,n) VALUES($1,'ns',$2,1)`, cfg.Registry.Service, id); err != nil {
			t.Fatal(err)
		}
		read := func() {
			t.Helper()
			s, err := c.Entity(ctx, "ThingView", "ns", id)
			if err != nil || s == nil || s.(*sqtState).N != 1 {
				t.Fatal(s, err)
			}
		}
		read()
		read()
		cfg.Registry, cfg.Cache = sqtRegistry(sqtColumns), CacheConfig{}
		cacheClient(t, cfg) // adds the nullable opt column
		read()
		read()
		if stats := c.CacheStats().Entities; stats.Hits != 2 || stats.Misses != 2 {
			t.Fatalf("expected first read after DDL to refill: %+v", stats)
		}
	})
}

func TestRoadmapEntityReplicaWrites(t *testing.T) {
	if os.Getenv("LOOM_TEST_PG") == "" {
		t.Skip("LOOM_TEST_PG unset")
	}
	cfg := plainCacheConfig(t)
	cfg.DB, cfg.SQLitePath = checkpointPG(t, nil), ""
	cfg.Cache = CacheConfig{Entities: []string{"NoteView"}}
	c := cacheClient(t, cfg)
	ctx := t.Context()
	id := uuid.New()
	if _, err := c.db.Exec(ctx, `INSERT INTO loom_entities(service,namespace,entity_type,id,data) VALUES($1,'ns','NoteView',$2,'{"count":1}')`, cfg.Registry.Service, id); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		state, err := c.Entity(ctx, "NoteView", "ns", id)
		if err != nil || state == nil || state.(*onlineNoteState).Count != 1 {
			t.Fatal(state, err)
		}
	}
	tx, err := c.db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, "SET LOCAL session_replication_role=replica"); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `UPDATE loom_entities SET data='{"count":2}' WHERE id=$1`, id); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		state, err := c.Entity(ctx, "NoteView", "ns", id)
		if err != nil || state == nil || state.(*onlineNoteState).Count != 2 {
			t.Fatal(state, err)
		}
	}
	if stats := c.CacheStats().Entities; stats.Hits != 2 || stats.Misses != 2 {
		t.Fatal(stats)
	}
}
