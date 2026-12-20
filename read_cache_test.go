package loom

import (
	"bytes"
	"fmt"
	"github.com/google/uuid"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func cacheClient(t testing.TB, conf Config) *Client {
	t.Helper()
	c, err := New(conf)
	if err != nil {
		t.Fatal(err)
	}
	if conf.DB == nil {
		t.Cleanup(func() { c.db.(*sqliteStorage).db.Close() })
	}
	if err = c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return c
}
func plainCacheConfig(t testing.TB) Config {
	reg := onlineRebuildRegistry(false)
	reg.Aggregates[0].NewState = func() AggregateState { return &onlineNoteState{} }
	return Config{SQLitePath: filepath.Join(t.TempDir(), "cached.db"), Registry: reg, Cache: CacheConfig{Aggregates: []string{"Note"}, MaxBytes: 4096}}
}
func TestCachedLoad(t *testing.T) {
	for _, pg := range []bool{false, true} {
		t.Run(map[bool]string{true: "postgres", false: "sqlite"}[pg], func(t *testing.T) {
			ctx := t.Context()
			conf := plainCacheConfig(t)
			if pg {
				conf.DB = checkpointPG(t, nil)
				conf.SQLitePath = ""
			}
			reader := cacheClient(t, conf)
			conf.Cache = CacheConfig{}
			writer := cacheClient(t, conf)
			id := uuid.New()
			load := func(ns string, v int, want string) {
				t.Helper()
				a, version, err := reader.Load(ctx, "Note", ns, id)
				if err != nil || version != v || a.(*onlineNoteState).Email != want || a.(*onlineNoteState).Count != v {
					t.Fatalf("state %+v version %d err %v", a, version, err)
				}
				a.(*onlineNoteState).Email = "mutated by caller"
			}
			add := func(value string) { appendNotes(t, writer, []uuid.UUID{id}, 1, map[string]any{"email": value}) }
			add("one")
			load("default", 1, "one")
			load("default", 1, "one")
			load("elsewhere", 0, "")
			if st := reader.CacheStats().Aggregates; st.Misses != 1 || st.Hits != 1 || st.Bytes == 0 {
				t.Fatal(st)
			}
			// No notification loop is running in either client.
			add("two")
			load("default", 2, "two")
			load("default", 2, "two")
			if _, err := writer.db.Exec(ctx, `DELETE FROM loom_events WHERE service=$1 AND aggregate_id=$2`, conf.Registry.Service, id); err != nil {
				t.Fatal(err)
			}
			load("default", 0, "")
			add("new")
			load("default", 1, "new")
			reader.ClearAggregateCache()
			if s := reader.CacheStats().Aggregates; s.Bytes != 0 {
				t.Fatal(s)
			}
			var wg sync.WaitGroup
			for range 12 {
				wg.Go(func() {
					a, v, e := reader.Load(ctx, "Note", "default", id)
					if e != nil || v != 1 || a.(*onlineNoteState).Email != "new" {
						t.Errorf("%+v %d %v", a, v, e)
					}
				})
			}
			wg.Wait()
			if s := reader.CacheStats().Aggregates; s.Bytes != int64(len(`{"email":"new","count":1}`)) {
				t.Fatal(s)
			}
			w := httptest.NewRecorder()
			reader.HTTPHandler().ServeHTTP(w, httptest.NewRequest("GET", "/perf", nil))
			if w.Code != 200 || !bytes.Contains(w.Body.Bytes(), []byte(`"aggregates":{"hits":`)) {
				t.Fatalf("missing stats: %d %.220s", w.Code, w.Body.String())
			}
		})
	}
}
func TestReadCacheEligibility(t *testing.T) {
	for _, tc := range []string{"pii", "secret", "snapshot", "unknown", "ttl", "budget"} {
		t.Run(tc, func(t *testing.T) {
			cfg := plainCacheConfig(t)
			a := cfg.Registry.Aggregates[0]
			switch tc {
			case "pii":
				a.StatePII = []string{"email"}
			case "secret":
				a.StateSecret = []string{"email"}
			case "snapshot":
				a.SnapshotEvery = 1
			case "unknown":
				cfg.Cache.Aggregates = []string{"bogus"}
			case "ttl":
				cfg.Cache.TTL = -1
			case "budget":
				cfg.Cache.MaxBytes = -1
			}
			if _, err := New(cfg); err == nil {
				t.Fatal("invalid configuration accepted")
			}
		})
	}
	cfg := plainCacheConfig(t)
	cfg.Registry.Events[0].PII = []string{"email"}
	cfg.Keys, _ = LocalKeys(bytes.Repeat([]byte{1}, 32))
	c := cacheClient(t, cfg)
	id := uuid.New()
	appendNotes(t, c, []uuid.UUID{id}, 1, map[string]any{"email": "private"})
	for range 2 {
		if _, _, err := c.Load(t.Context(), "Note", "default", id); err != nil {
			t.Fatal(err)
		}
	}
	if stats := c.CacheStats().Aggregates; stats.Bytes != 0 || stats.Hits != 0 {
		t.Fatal(stats)
	}
}
func TestReadCacheExpiration(t *testing.T) {
	cfg := plainCacheConfig(t)
	cfg.Cache.TTL = time.Nanosecond
	c := cacheClient(t, cfg)
	id := uuid.New()
	appendNotes(t, c, []uuid.UUID{id}, 1, map[string]any{})
	for range 2 {
		if _, _, err := c.Load(t.Context(), "Note", "default", id); err != nil {
			t.Fatal(err)
		}
	}
	if stats := c.CacheStats().Aggregates; stats.Evictions != 1 || stats.Hits != 0 {
		t.Fatal(stats)
	}
}
func BenchmarkReadCache(b *testing.B) {
	for _, n := range []int{1, 100, 1000} {
		for _, cached := range []bool{false, true} {
			b.Run(fmt.Sprintf("events=%d/cached=%v", n, cached), func(b *testing.B) {
				cfg := plainCacheConfig(b)
				if !cached {
					cfg.Cache = CacheConfig{}
				}
				c := cacheClient(b, cfg)
				id := uuid.New()
				ctx := b.Context()
				tx, err := c.db.Begin(ctx)
				if err != nil {
					b.Fatal(err)
				}
				defer tx.Rollback(ctx)
				for i := 1; i <= n; i++ {
					_, err = tx.Exec(ctx, `INSERT INTO loom_events(service,namespace,aggregate_type,aggregate_id,version,type,data) VALUES($1,'default','Note',$2,$3,'Noted','{}')`, cfg.Registry.Service, id, i)
					if err != nil {
						b.Fatal(err)
					}
				}
				if err := tx.Commit(ctx); err != nil {
					b.Fatal(err)
				}
				load := func() {
					s, v, e := c.Load(ctx, "Note", "default", id)
					if e != nil || v != n || s.(*onlineNoteState).Count != n {
						b.Fatal(s, v, e)
					}
				}
				load()
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					load()
				}
			})
		}
	}
}
