package loom

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/e2e"
)

// A client with Config.ResourcesDisabled shares a registry that declares
// resources with clients that manage them, and leaves the resources to those.
func TestProductGapG05(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		h := newIntentTurns(t, store) // a client that manages them
		config := func(change func(*Config)) Config {
			cfg := Config{Registry: h.reg, DB: store.DB, SQLitePath: store.SQLitePath, Generation: -1, Logger: slog.New(slog.DiscardHandler)}
			change(&cfg)
			return cfg
		}
		disable := func(cfg *Config) { cfg.ResourcesDisabled = true }
		disabled := func(t *testing.T, command bool) *intentTurns {
			return &intentTurns{Client: openResourceTest(t, config(disable)), driver: h.driver, def: h.def, command: command}
		}

		t.Run("validation stays strict by default", func(t *testing.T) {
			for name, wrong := range map[string]struct {
				change func(*Config)
				want   string
			}{
				"nothing":            {func(*Config) {}, `requires a registered driver "fake"`},
				"no driver":          {func(cfg *Config) { cfg.ResourceInstallationID = uuid.New() }, `requires a registered driver "fake"`},
				"no installation ID": {func(cfg *Config) { cfg.ResourceDrivers = map[string]ResourceDriver{"fake": h.driver} }, "Config.ResourceInstallationID"},
				"disabled runner":    {func(cfg *Config) { cfg.ResourcesDisabled, cfg.ResourceRunner = true, true }, "Config.ResourcesDisabled"},
			} {
				if _, err := New(config(wrong.change)); err == nil || !strings.Contains(err.Error(), wrong.want) {
					t.Errorf("%s: New answered %v, want %q", name, err, wrong.want)
				}
			}
		})

		says := map[string]func(context.Context) error{"Hold": holdPod("job"), "Restart": restartPod("job"), "Release": releasePod}
		for name, command := range map[string]bool{"command": true, "no command": false} {
			t.Run("beside a holder/"+name, func(t *testing.T) {
				h.command = command
				in := newResourceTestInstance()
				h.turn(t, in, holdPod("job"))
				d := disabled(t, command)
				told := d.turn(t, in, func(context.Context) error { return nil })
				if r, ok := told.Resource("pod"); !ok || r.Status != ResourceRequested {
					t.Fatalf("the look was told %+v", told.Resources)
				}
				for call, say := range says {
					d.refused(t, in, ErrResourcesDisabled, say)
					// The look may go on without it.
					var err error
					before := len(h.attempts(t, in))
					d.turn(t, in, func(ctx context.Context) error { err = say(ctx); return nil })
					if !errors.Is(err, ErrResourcesDisabled) || !strings.Contains(err.Error(), call) || len(h.attempts(t, in)) != before {
						t.Fatalf("%s answered %v", call, err)
					}
				}

				// What runs is released before the loop ends.
				a := h.attempts(t, in)[0]
				h.observe(t, a, ResourceRunning)
				d = disabled(t, command) // it has learned nothing yet
				d.turn(t, in, ended)
				if a = h.attempts(t, in)[0]; a.desired != resourceRelease || a.status == ResourceReleased {
					t.Fatalf("after LookDone %+v", a)
				}
				if _, ok, err := d.LoopDue(t.Context(), in.aggregate, in.namespace, in.id); err != nil || !ok {
					t.Fatalf("the loop has gone while its resource is held: %v", err)
				}
				// Nor does another such client look at a loop that is ending.
				execResource(t, h.Client, `UPDATE loom_loop_due SET next_look=$2, leased_until=NULL WHERE aggregate_id=$1`, in.id, time.Now().Add(-time.Hour))
				d = disabled(t, command)
				d.def.Look = func(context.Context) ([]Command, error) { t.Error("looked at an ending loop"); return nil, nil }
				if _, err := d.lookDue(t.Context(), 1); err != nil {
					t.Fatal(err)
				}
				if _, err := d.DeleteStream(t.Context(), in.namespace, in.id); command && !errors.Is(err, errResourceDeletion) {
					t.Fatalf("deleting a stream that holds a resource: %v", err)
				}
			})
		}

		t.Run("it administers nothing", func(t *testing.T) {
			d := disabled(t, false)
			if _, err := d.TrustResources(t.Context(), resourceTestAuthority(h.Client, uuid.Nil)); !errors.Is(err, ErrResourcesDisabled) {
				t.Fatal(err)
			}
			if _, err := d.InspectResourceInventory(t.Context()); !errors.Is(err, ErrResourcesDisabled) {
				t.Fatal(err)
			}
		})

		t.Run("it never sweeps", func(t *testing.T) {
			var lists atomic.Int32
			driver := &inventoryTestDriver{onList: func() { lists.Add(1) }}
			log := &reportedLog{}
			looked := make(chan struct{}, 100)
			h.def.Look = func(context.Context) ([]Command, error) { looked <- struct{}{}; return nil, nil }
			start := func(change func(*Config)) (stop func()) {
				c := openResourceTest(t, config(change))
				ctx, cancel := context.WithCancel(t.Context())
				if err := c.Start(ctx, 20*time.Millisecond); err != nil {
					t.Fatal(err)
				}
				return cancel
			}
			// The driver is there to see that it is not asked.
			stop := start(func(cfg *Config) {
				cfg.ResourcesDisabled, cfg.ResourceSweepCleanup = true, true
				cfg.ResourceDrivers, cfg.ResourceInstallationID = map[string]ResourceDriver{"fake": driver}, h.resourceInstallationID
				cfg.Logger = slog.New(slog.NewTextHandler(log, nil))
			})
			defer stop()
			in := newResourceTestInstance()
			execResource(t, h.Client, `INSERT INTO loom_loop_due (service, aggregate_type, namespace, aggregate_id, next_look) VALUES ('Lease',$1,$2,$3,$4)`,
				in.aggregate, in.namespace, in.id, time.Now().Add(-time.Hour))
			select {
			case <-looked:
			case <-time.After(20 * time.Second):
				t.Fatal("a started client made no look")
			}
			time.Sleep(3 * LoopSoon) // a runner sweeps as soon as it leads
			sweeps := func() int {
				return countResource(t, h.Client, `SELECT count(*) FROM loom_resource_audit WHERE action='sweep'`)
			}
			if lists.Load() != 0 || sweeps() != 0 || strings.Contains(log.String(), "resource") {
				t.Fatalf("%d inventories, %d sweeps, log %s", lists.Load(), sweeps(), log.String())
			}
			stop()

			// The same store and driver are swept by a client that manages them.
			execResource(t, h.Client, `DELETE FROM loom_resources`)
			defer start(func(cfg *Config) {
				cfg.ResourceRunner = true
				cfg.ResourceDrivers, cfg.ResourceInstallationID = map[string]ResourceDriver{"fake": driver}, h.resourceInstallationID
			})()
			eventually(t, "the runner's sweep", func() bool { return lists.Load() > 0 })
		})

		t.Run("on a store nobody has bound", func(t *testing.T) {
			execResource(t, h.Client, `DELETE FROM loom_resource_bindings`)
			for _, command := range []bool{true, false} {
				d := disabled(t, command)
				ctx, stop := context.WithCancel(t.Context())
				defer stop()
				h.def.Look = func(context.Context) ([]Command, error) { return nil, nil }
				if err := d.Start(ctx, time.Hour); err != nil {
					t.Fatal(err)
				}
				stop()
				d = disabled(t, command)
				in := newResourceTestInstance()
				if err := d.Dispatch(t.Context(), &intentCommand{CommandBase: CommandBase{Namespace: in.namespace, AggregateID: in.id}}); err != nil {
					t.Fatal(err)
				}
				if n := d.events(t, in); n != 1 {
					t.Fatalf("%d events", n)
				}
				d.refused(t, in, ErrResourcesDisabled, holdPod("job"))
				d.turn(t, in, ended)
				if _, ok, err := d.LoopDue(t.Context(), in.aggregate, in.namespace, in.id); err != nil || !command && ok {
					t.Fatalf("the loop did not end: %v", err)
				}
				if _, err := d.DeleteStream(t.Context(), in.namespace, in.id); err != nil {
					t.Fatal(err)
				}
				if n := countResource(t, h.Client, `SELECT count(*) FROM loom_resource_instances WHERE aggregate_id=$1`, in.id); n != 0 {
					t.Fatalf("%d resource rows", n)
				}
			}
		})
	})
}
