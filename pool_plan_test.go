package loom

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/google/uuid"
)

// TestStartRefusesAPoolThatStepsAndTimersCanFill starts clients with settings of
// the user's own. The smallest pool that Start accepts has all of the timers and
// reactions asked for keep a connection at the same moment, and then each gets a
// second one. Start names that number for a pool with one less.
func TestStartRefusesAPoolThatStepsAndTimersCanFill(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, is := range []struct {
			timers, steps, processes int
			least                    int32
			together                 int // how many hold a connection at once
		}{
			{timers: 4, steps: 3, processes: 8, least: 10, together: 7},
			{timers: 4, processes: 8, least: 8, together: 5},
			{steps: 3, processes: 8, least: 7, together: 4},
			{timers: 2, steps: 20, processes: 3, least: 8, together: 5}, // a process reacts to one event at a time
			{timers: 1, steps: 1, processes: 8, least: 4, together: 1},  // in turn
			{timers: 1, processes: 8, least: 4, together: 1},
			{timers: 2, steps: 20, least: 4, together: 2}, // projections need no second one
		} {
			t.Run(fmt.Sprintf("timers %d, steps %d of %d", is.timers, is.steps, is.processes), func(t *testing.T) {
				own := store.Another(t)
				var c *Client
				var reads atomic.Int64
				cfg := sharedConfig(own, is.processes, &c, &reads)
				cfg.TimerConcurrency, cfg.StepConcurrency = is.timers, is.steps
				if own.Postgres() {
					cfg.DB = timerPool(t, own, is.least-1)
					c = openCloseTest(t, cfg)
					err := c.Start(context.Background(), closePoll)
					if closed := c.Close(context.Background()); closed != nil {
						t.Fatal(closed)
					}
					if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("set it to at least %d", is.least)) {
						t.Fatalf("a pool of %d: %v", is.least-1, err)
					}
					if lower := strings.Contains(err.Error(), "lower (with 1, a pool of"); lower != (is.timers > 1 || is.steps > 1) {
						t.Fatalf("what to lower: %v", err)
					}
					cfg.DB = timerPool(t, own, is.least)
				}

				// Each holds its transaction until as many do as should fit. On
				// SQLite only one can write, so nobody waits for the others.
				var holding atomic.Int64
				all := make(chan struct{})
				read := cfg.Registry.Aggregates[0].Commands[1]
				handle := read.Handle
				read.Handle = func(ctx context.Context, state AggregateState, cmd Command) ([]any, error) {
					if holding.Add(1) == int64(is.together) {
						close(all)
					}
					if own.Postgres() {
						select {
						case <-all:
						case <-ctx.Done():
							return nil, ctx.Err()
						}
					}
					return handle(ctx, state, cmd)
				}
				c = openCloseTest(t, cfg)
				events, timers := 5, 20
				if !own.Postgres() {
					events, timers = 1, 4 // each commit waits for the disk
				}
				for range events {
					if err := c.Dispatch(t.Context(), noteLease()); err != nil {
						t.Fatal(err)
					}
				}
				for range timers {
					if err := c.Schedule(t.Context(), At(sharedRead(), nowUTC().Add(-time.Hour))); err != nil {
						t.Fatal(err)
					}
				}
				ctx, cancel := context.WithCancel(context.Background())
				defer func() {
					cancel()
					if err := c.Close(context.Background()); err != nil {
						t.Error(err)
					}
				}()
				if err := c.Start(ctx, closePoll); err != nil {
					t.Fatalf("a pool of %d: %v", is.least, err)
				}
				eventually(t, "every timer and reaction to have had two connections", func() bool {
					return reads.Load() == int64(events*is.processes+timers)
				})
			})
		}
	})
}

// TestThePoolPlanByDefault has the table of docs/cloud-run.md.
func TestThePoolPlanByDefault(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if !store.Postgres() {
			return
		}
		for have, want := range map[int32]poolPlan{
			4: {1, 1, 1}, 5: {2, 1, 1}, 6: {3, 2, 2}, 7: {4, 3, 3}, 10: {6, 5, 5}, 16: {9, 8, 8},
		} {
			var c *Client
			var out strings.Builder
			cfg := sharedConfig(store, 8, &c, new(atomic.Int64))
			cfg.DB, cfg.Logger = timerPool(t, store, have), slog.New(slog.NewTextHandler(&out, nil))
			c = openResourceTest(t, cfg)
			if got, err := c.planPool(t.Context(), true); err != nil || got != want {
				t.Errorf("MaxConns %d: %+v, %v, want %+v", have, got, err, want)
			}
			warning := map[int32]string{4: "for_two=5", 5: "for_two=6"}[have]
			if warned := out.String(); warning == "" && warned != "" || !strings.Contains(warned, warning) {
				t.Errorf("MaxConns %d: logged %q, want %q", have, warned, warning)
			}
		}
	})
}

// TestThePoolPlanAlwaysLeavesAConnection goes through many sizes and settings.
func TestThePoolPlanAlwaysLeavesAConnection(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if !store.Postgres() {
			return
		}
		for have := range int32(24) {
			have++
			pool := timerPool(t, store, have)
			for _, processes := range []int{0, 1, 3, 20} {
				var client *Client
				cfg := sharedConfig(store, processes, &client, new(atomic.Int64))
				cfg.DB, cfg.Logger = pool, slog.New(slog.DiscardHandler)
				for _, steps := range []int{0, 1, 2, 8} {
					cfg.StepConcurrency = steps
					c := openResourceTest(t, cfg)
					for _, timers := range []int{0, 1, 2, 8} {
						c.timerConcurrency = timers
						for _, leads := range []bool{processes > 0, true} {
							for _, c.resourceRunner = range []bool{false, true} {
								is := fmt.Sprintf("MaxConns %d, processes %d, steps %d, timers %d, leads %t, runner %t", have, processes, steps, timers, leads, c.resourceRunner)
								kept, _ := c.keptConnections(leads)
								plan, err := c.planPool(t.Context(), leads)
								if err != nil {
									if timers <= 1 && min(steps, processes) <= 1 && int(have) >= kept+2 {
										t.Errorf("%s: refused: %v", is, err)
									}
									continue
								}
								if kept+plan.shares+1 > int(have) || plan.shares < 1 || plan.timers < 1 || plan.timers > plan.shares || plan.steps > plan.shares {
									t.Errorf("%s: %+v does not fit", is, plan)
								}
								if processes > 0 && plan.shares > 1 && (plan.timers == plan.shares || plan.steps == plan.shares || plan.steps == 0) {
									t.Errorf("%s: %+v lets one kind take every share", is, plan)
								}
								if timers > 0 && plan.timers != timers || steps > 0 && plan.steps != min(steps, processes) {
									t.Errorf("%s: %+v is not what was asked for", is, plan)
								}
								if before := max(2, int(have)/2) + 1; timers == 0 && steps == 0 && plan.shares > before {
									t.Errorf("%s: %+v, but v0.223.0 had at most %d at once", is, plan, before)
								}
							}
						}
					}
				}
			}
		}
	})
}

type sharedNotes struct{ N int }

func (*sharedNotes) Fold(string, any) error { return nil }

// TestWaitingForAShareHoldsUpNobodyElse has a function hang on the smallest
// pool, where it has the only share. The reactions wait for it, and neither the
// projections nor a leader that would yield wait for them.
func TestWaitingForAShareHoldsUpNobodyElse(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if !store.Postgres() {
			return
		}
		const processes, events = 8, 3
		g := newCloseGate(t)
		var c *Client
		var reads atomic.Int64
		cfg := sharedConfig(store, processes, &c, &reads)
		cfg.DB = timerPool(t, store, 4)
		cfg.Registry.Projections = []*ProjectionDef{{
			Name: "notes", Entity: "Note", Events: []string{"LeaseNoted"},
			NewState: func() EntityState { return &sharedNotes{} }, EntityID: func(evt *Event) uuid.UUID { return evt.AggregateID },
		}}
		c = openCloseTest(t, cfg)
		if err := c.Every("hangs", time.Hour, func(context.Context) error { g.wait(); return nil }); err != nil {
			t.Fatal(err)
		}
		startCloseTest(t, c)
		defer func() {
			g.release()
			if err := c.Close(context.Background()); err != nil {
				t.Error(err)
			}
		}()
		g.reached(t, "the function")
		for range events {
			if err := c.Dispatch(t.Context(), noteLease()); err != nil {
				t.Fatal(err)
			}
		}
		eventually(t, "every process to wait", func() bool { return len(c.shares.steps) == cap(c.shares.steps) })
		eventually(t, "the projection", func() bool {
			return countResource(t, c, `SELECT count(*) FROM loom_entities WHERE entity_type = 'Note'`) == events
		})
		eventually(t, "no step to be in flight", func() bool { return c.procSteps.Load() == 0 })
		if n := reads.Load(); n != 0 {
			t.Fatalf("%d reactions ran beside the function", n)
		}
		// One that waited while the lease went to another and came back begins
		// anew from the checkpoint.
		c.leader.term.Add(1)
		g.release()
		eventually(t, "every reaction", func() bool { return reads.Load() == processes*events })
	})
}
