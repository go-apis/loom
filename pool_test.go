package loom

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/go-apis/loom/internal/e2e"
)

// Start counts the connections a client may keep and those it works with, and
// refuses a smaller pool before any worker runs.
func TestProductGapG03(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if !store.Postgres() {
			// It has no pool to size: nothing is refused.
			c := openResourceTest(t, Config{SQLitePath: store.SQLitePath, Registry: noteReactions(nil), Generation: -1})
			if err := c.Migrate(t.Context()); err != nil {
				t.Fatal(err)
			}
			if err := c.Start(t.Context(), time.Second); err != nil {
				t.Fatal(err)
			}
			return
		}
		sized := func(t *testing.T, conns int32, trace *statementCounter) *pgxpool.Pool {
			t.Helper()
			cfg := store.DB.Config()
			cfg.MaxConns = conns
			if trace != nil {
				cfg.ConnConfig.Tracer = trace
			}
			pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(pool.Close)
			return pool
		}
		if err := openResourceTest(t, Config{DB: store.DB, Registry: noteReactions(nil), Generation: -1}).Migrate(t.Context()); err != nil {
			t.Fatal(err)
		}

		plain := func(cfg *Config) { cfg.Registry = snapshotDispatchRegistry(0) }
		process := func(cfg *Config) { cfg.Registry = noteReactions(nil) }
		hook := func(cfg *Config) {
			plain(cfg)
			cfg.OnRunnerLag = func(context.Context, RunnerLag) {}
		}
		runner := func(cfg *Config) {
			held := resourceTestConfig(store, &inventoryTestDriver{})
			cfg.ResourceRunner, cfg.ResourceDrivers, cfg.ResourceInstallationID = true, held.ResourceDrivers, held.ResourceInstallationID
		}
		for _, is := range []struct {
			name   string
			config func(*Config)
			least  int32
			kept   string
		}{
			{"neither lease", plain, 3, "keep 1 connections of its pool (one to LISTEN)"},
			{"a process", process, 4, "keep 2 connections of its pool (one to LISTEN, one for the process lease)"},
			{"a hook", hook, 4, "keep 2 connections of its pool (one to LISTEN, one for the process lease)"},
			{"a resource runner", func(cfg *Config) { plain(cfg); runner(cfg) }, 4, "(one to LISTEN, one for the resource lease)"},
			{"a process and a resource runner", func(cfg *Config) { process(cfg); runner(cfg) }, 5, "keep 3 connections"},
		} {
			t.Run(is.name, func(t *testing.T) {
				for conns := int32(1); conns <= is.least; conns++ {
					trace, bus := &statementCounter{}, &startupBus{}
					cfg := Config{DB: sized(t, conns, trace), Bus: bus, Generation: -1}
					is.config(&cfg)
					// A process of another service's events subscribes to the bus.
					cfg.Registry.Events = append(cfg.Registry.Events, &EventDef{Name: "Remote", Service: "other"})
					cfg.Registry.Processes = append(cfg.Registry.Processes, &ReactorDef{Name: "remote", Events: []string{"Remote"}})
					c := openResourceTest(t, cfg)
					ctx, stop := context.WithTimeout(t.Context(), 20*time.Second)
					err := c.Start(ctx, 10*time.Millisecond)
					if conns == is.least {
						if err != nil {
							t.Fatalf("a pool of %d was refused: %v", conns, err)
						}
						eventually(t, "the listener", func() bool {
							return strings.Contains(strings.Join(trace.take(), "\n"), "LISTEN")
						})
						stop()
						continue
					}
					if err == nil || !strings.Contains(err.Error(), is.kept) ||
						!strings.HasSuffix(err.Error(), fmt.Sprintf("MaxConns is %d, set it to at least %d", conns, is.least)) {
						t.Fatalf("a pool of %d: %v", conns, err)
					}
					trace.take() // what Start asked itself
					time.Sleep(50 * time.Millisecond)
					if ran := trace.take(); len(ran) > 0 || bus.calls > 0 || c.beatNudge != nil {
						t.Fatalf("a pool of %d: work began although Start failed: %d subscriptions, %q", conns, bus.calls, ran)
					}
					if c.started.Load() {
						t.Fatal("a refused client counts as started")
					}
					stop()
				}
			})
		}

		// With the least pool, long background work leaves room for a caller, and
		// a caller that holds a connection leaves room for the runners.
		t.Run("foreground work", func(t *testing.T) {
			var reacted atomic.Int64
			pool := sized(t, 4, nil)
			c := openResourceTest(t, Config{DB: pool, Registry: noteReactions(&reacted), Generation: -1})
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			if err := c.Start(ctx, 20*time.Millisecond); err != nil {
				t.Fatal(err)
			}
			eventually(t, "the process lease and the listener", func() bool {
				var listens bool
				err := store.DB.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE datname=current_database() AND query LIKE 'LISTEN %')`).Scan(&listens)
				return err == nil && listens && c.Leading()
			})
			busy, err := pool.Acquire(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer busy.Release()
			const notes = 10
			cmd := snapshotCommand()
			for range notes {
				if err := c.Dispatch(ctx, cmd); err != nil {
					t.Fatal(err)
				}
			}
			if _, version, err := c.Load(ctx, "Note", "default", cmd.AggregateID); err != nil || version != notes {
				t.Fatalf("version %d, %v", version, err)
			}
			eventually(t, "every reaction", func() bool { return reacted.Load() >= notes })
		})
	})
}

// noteReactions is a service with a process of its own events, which contests
// the process lease.
func noteReactions(reacted *atomic.Int64) *Registry {
	r := snapshotDispatchRegistry(0)
	r.Processes = []*ReactorDef{{Name: "onNote", Events: []string{"Noted"},
		React: func(context.Context, *Event) ([]Command, error) {
			if reacted != nil {
				reacted.Add(1)
			}
			return nil, nil
		}}}
	return r
}
