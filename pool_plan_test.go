package loom

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/google/uuid"
)

// TestStartRefusesAPoolThatStepsAndTimersCanFill starts clients with settings of
// the user's own. The smallest pool that has room for them has all of the timers and
// reactions asked for keep a connection at the same moment, and then each gets a
// second one. Start names that number for a pool with one less: it refuses that for its reactions, and
// lets fewer timers fire there.
func TestStartRefusesAPoolThatStepsAndTimersCanFill(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, is := range []struct {
			timers, steps, processes int
			least                    int32
			runs                     int32 // the pool for the handlers here, if v0.223.0 could stop on the least one too
			together                 int   // how many hold a connection at once
		}{
			{timers: 4, steps: 3, processes: 8, least: 17, together: 7},
			{timers: 4, processes: 8, least: 27, together: 12},
			{steps: 3, processes: 8, least: 7, together: 4},
			{timers: 2, steps: 20, processes: 3, least: 13, together: 5}, // a process reacts to one event at a time
			{timers: 1, steps: 1, processes: 8, least: 4, runs: 5, together: 2},
			{timers: 1, processes: 8, least: 4, runs: 7, together: 4},
			{timers: 2, steps: 20, least: 6, together: 2}, // projections need no second one
		} {
			t.Run(fmt.Sprintf("timers %d, steps %d of %d", is.timers, is.steps, is.processes), func(t *testing.T) {
				own := store.Another(t)
				var c *Client
				var reads atomic.Int64
				cfg := sharedConfig(own, is.processes, &c, &reads)
				cfg.TimerConcurrency, cfg.StepConcurrency = is.timers, is.steps
				if own.Postgres() {
					var out strings.Builder
					discard := cfg.Logger
					cfg.DB, cfg.Logger = timerPool(t, own, is.least-1), slog.New(slog.NewTextHandler(&out, nil))
					c = openCloseTest(t, cfg)
					err := c.Start(context.Background(), closePoll)
					if closed := c.Close(context.Background()); closed != nil {
						t.Fatal(closed)
					}
					if is.timers > 1 {
						warned := strings.Count(out.String(), "Config.TimerConcurrency")
						if err != nil || warned != 1 || !strings.Contains(out.String(), fmt.Sprintf("asked=%d timers=%d enough_for_asked=%d", is.timers, is.timers-1, is.least)) {
							t.Fatalf("a pool of %d: %v, and logged %s", is.least-1, err, out.String())
						}
					} else {
						if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("set it to at least %d", is.least)) {
							t.Fatalf("a pool of %d: %v", is.least-1, err)
						}
						if lower := strings.Contains(err.Error(), "lower (with 1, a pool of"); lower != (is.steps > 1) {
							t.Fatalf("what to lower: %v", err)
						}
					}
					cfg.DB, cfg.Logger = timerPool(t, own, is.least), discard
					c = openCloseTest(t, cfg)
					if plan, err := c.planPool(t.Context(), is.processes > 0); err != nil || is.timers > 0 && plan.timers != is.timers {
						t.Fatalf("a pool of %d: %+v, %v", is.least, plan, err)
					}
					if is.runs > 0 {
						cfg.DB = timerPool(t, own, is.runs)
					}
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

// TestThePoolPlanByDefault has pools beside 8 processes. With nothing set one timer fires on each of them, and the reactions
// are as many as in v0.223.0. With TimerConcurrency 8 as many fire as fit.
func TestThePoolPlanByDefault(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if !store.Postgres() {
			return
		}
		for have, want := range map[int32]poolPlan{
			4: {1, 2}, 5: {1, 2}, 6: {1, 3}, 7: {1, 3}, 10: {1, 5}, 13: {1, 6}, 22: {1, 8}, 23: {2, 8}, 34: {7, 8}, 35: {8, 8}, 40: {8, 8},
		} {
			var c *Client
			var out strings.Builder
			cfg := sharedConfig(store, 8, &c, new(atomic.Int64))
			cfg.DB, cfg.Logger = timerPool(t, store, have), slog.New(slog.NewTextHandler(&out, nil))
			c = openResourceTest(t, cfg)
			one := poolPlan{timers: 1, steps: want.steps}
			if got, err := c.planPool(t.Context(), true); err != nil || got != one {
				t.Errorf("MaxConns %d: %+v, %v, want %+v", have, got, err, one)
			}
			warning := map[int32]string{4: "enough=7 enough_with_step_concurrency_1=5", 5: "enough=7", 6: "enough=7"}[have]
			logged := out.String()
			if warned := strings.Contains(logged, "level=WARN"); warned != (warning != "") || !strings.Contains(logged, warning) {
				t.Errorf("MaxConns %d: logged %q, want %q", have, logged, warning)
			}
			if says := fmt.Sprintf("max_conns=%d for_two=%d", have, max(23, have)); !strings.Contains(logged, says) {
				t.Errorf("MaxConns %d: logged %q, want %q", have, logged, says)
			}
			c.timerConcurrency = 8
			if got, err := c.planPool(t.Context(), true); err != nil || got != want {
				t.Errorf("MaxConns %d, TimerConcurrency 8: %+v, %v, want %+v", have, got, err, want)
			}
		}
	})
}

// TestTheTableOfPoolSizes has the one of docs/cloud-run.md: from which size on Start accepts a pool and has nothing to warn of, with
// nothing set, and lets two and eight timers fire at once with TimerConcurrency 8.
func TestTheTableOfPoolSizes(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if !store.Postgres() {
			return
		}
		for _, is := range []struct {
			processes                int
			leads                    bool
			least, warns, two, eight int32
		}{
			{0, false, 3, 3, 6, 18}, {0, true, 4, 4, 7, 19}, {1, true, 4, 5, 9, 21}, {2, true, 4, 6, 11, 23}, {3, true, 4, 7, 13, 25}, {8, true, 4, 7, 23, 35}, {20, true, 4, 7, 47, 59},
		} {
			var least, quiet, two, eight int32
			for have := int32(1); have <= 60; have++ {
				var client *Client
				var out strings.Builder
				cfg := sharedConfig(store, is.processes, &client, new(atomic.Int64))
				cfg.DB, cfg.Logger = timerPool(t, store, have), slog.New(slog.NewTextHandler(&out, nil))
				c := openResourceTest(t, cfg)
				if _, err := c.planPool(t.Context(), is.leads); err != nil {
					continue
				}
				if least == 0 {
					least = have
				}
				if strings.Contains(out.String(), "level=WARN") {
					quiet = 0
				} else if quiet == 0 {
					quiet = have
				}
				c.timerConcurrency = 8
				plan, err := c.planPool(t.Context(), is.leads)
				if err != nil {
					t.Fatal(err)
				}
				if two == 0 && plan.timers >= 2 {
					two = have
				}
				if eight == 0 && plan.timers == 8 {
					eight = have
				}
				if two > 0 && plan.timers < 2 || eight > 0 && plan.timers != 8 {
					t.Errorf("%+v: %d timers on a pool of %d, and more on a smaller one", is, plan.timers, have)
				}
			}
			if least != is.least || quiet != is.warns || two != is.two || eight != is.eight {
				t.Errorf("%+v: %d, %d, %d, %d", is, least, quiet, two, eight)
			}
		}
	})
}

// TestThePoolPlanAlwaysLeavesAConnection goes through every pool up to 40, and every TimerConcurrency up to 8. Whatever
// that says, as many processes react at once as in v0.223.0. More than one timer fires only if all that they
// and the reactions may hold leaves one connection, and Start warns once, with the pool that has room, if that is fewer than asked for.
func TestThePoolPlanAlwaysLeavesAConnection(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if !store.Postgres() {
			// Loom opens as many connections there as the settings need, so nothing is lowered.
			for _, processes := range []int{0, 1, 8} {
				for timers := range 9 {
					var client *Client
					cfg := sharedConfig(store, processes, &client, new(atomic.Int64))
					cfg.TimerConcurrency = timers
					want := poolPlan{timers: max(1, timers), steps: min(processes, 2)}
					if plan, err := openResourceTest(t, cfg).planPool(t.Context(), true); err != nil || plan != want {
						t.Errorf("processes %d, timers %d: %+v, %v, want %+v", processes, timers, plan, err, want)
					}
				}
			}
			return
		}
		for have := range int32(40) {
			have++
			pool := timerPool(t, store, have)
			for _, processes := range []int{0, 1, 3, 20} {
				var client *Client
				var out strings.Builder
				cfg := sharedConfig(store, processes, &client, new(atomic.Int64))
				cfg.DB, cfg.Logger = pool, slog.New(slog.NewTextHandler(&out, nil))
				for _, steps := range []int{0, 1, 2, 8} {
					cfg.StepConcurrency = steps
					c := openResourceTest(t, cfg)
					before := steps // as v0.223.0 has it: client.go:471, runner_poll.go:33
					if steps == 0 {
						before = max(2, int(have)/2)
					}
					before = min(before, processes)
					for timers := range 9 {
						c.timerConcurrency = timers
						for _, leads := range []bool{processes > 0, true} {
							for _, c.resourceRunner = range []bool{false, true} {
								is := fmt.Sprintf("MaxConns %d, processes %d, steps %d, timers %d, leads %t, runner %t", have, processes, steps, timers, leads, c.resourceRunner)
								kept, _ := c.keptConnections(leads)
								fits := func(timers int) bool { return kept+2*(before+timers)+1 <= int(have) }
								out.Reset()
								plan, err := c.planPool(t.Context(), leads)
								if err != nil {
									if min(steps, processes) <= 1 && int(have) >= kept+2 {
										t.Errorf("%s: refused: %v", is, err)
									}
									continue
								}
								if plan.steps != before {
									t.Errorf("%s: %+v, but in v0.223.0 %d processes reacted at once", is, plan, before)
								}
								if plan.timers < 1 || plan.timers > 1 && !fits(plan.timers) || min(steps, processes) > 1 && kept+1+plan.steps+1 > int(have) {
									t.Errorf("%s: %+v does not fit", is, plan)
								}
								if plan.timers > max(1, timers) || plan.timers < timers && fits(plan.timers+1) {
									t.Errorf("%s: %+v is not as many timers as were asked for and fit", is, plan)
								}
								lowered := fmt.Sprintf("asked=%d timers=%d enough_for_asked=", timers, plan.timers)
								if warns := strings.Count(out.String(), "level=WARN"); plan.timers < timers && (warns != 1 || !strings.Contains(out.String(), lowered)) ||
									plan.timers >= timers && strings.Contains(out.String(), "enough_for_asked") {
									t.Errorf("%s: %+v, and logged %s", is, plan, out.String())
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

// TestWaitingForAShareHoldsUpNobodyElse has a reaction hang that has the only share: the test has the
// others. The other processes wait for it, and neither the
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
		cfg.DB = timerPool(t, store, 8)
		var hangs sync.Once
		for _, p := range cfg.Registry.Processes {
			p.React = func(context.Context, *Event) ([]Command, error) {
				hangs.Do(g.wait)
				return []Command{sharedRead()}, nil
			}
		}
		cfg.Registry.Projections = []*ProjectionDef{{
			Name: "notes", Entity: "Note", Events: []string{"LeaseNoted"},
			NewState: func() EntityState { return &sharedNotes{} }, EntityID: func(evt *Event) uuid.UUID { return evt.AggregateID },
		}}
		c = openCloseTest(t, cfg)
		startCloseTest(t, c)
		for range cap(c.shares.steps) - 1 {
			end, err := c.shares.forStep(t.Context(), func() func() { return func() {} })
			if err != nil {
				t.Fatal(err)
			}
			defer end()
		}
		defer func() {
			g.release()
			if err := c.Close(context.Background()); err != nil {
				t.Error(err)
			}
		}()
		for range events {
			if err := c.Dispatch(t.Context(), noteLease()); err != nil {
				t.Fatal(err)
			}
		}
		g.reached(t, "the reaction")
		eventually(t, "the projection", func() bool {
			return countResource(t, c, `SELECT count(*) FROM loom_entities WHERE entity_type = 'Note'`) == events
		})
		eventually(t, "no step to be in flight but that one", func() bool { return c.procSteps.Load() == 1 })
		if n := reads.Load(); n != 0 {
			t.Fatalf("%d reactions ran beside it", n)
		}
		// One that waited while the lease went to another and came back begins
		// anew from the checkpoint.
		c.leader.term.Add(1)
		g.release()
		eventually(t, "every reaction", func() bool { return reads.Load() == processes*events })
	})
}

// TestReactionsOutsideTheStepsComeOnTop has each kind of client that reacts or dispatches in the background
// without a share. If it sets TimerConcurrency above 1 it gets what fits, and the log says once what comes on top. With
// nothing set it fires one timer, as any other client.
func TestReactionsOutsideTheStepsComeOnTop(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for what, with := range map[string]func(*Config){
			"": func(*Config) {},
			"deliveries from the bus": func(cfg *Config) {
				cfg.Registry.Events = append(cfg.Registry.Events, &EventDef{Name: "Paid", Service: "Billing", SchemaVersion: 1, New: func() any { return &intentEvent{} }})
				cfg.Registry.Processes = append(cfg.Registry.Processes, &ReactorDef{Name: "pays", Events: []string{"Paid"}, From: FromOrigin,
					React: func(context.Context, *Event) ([]Command, error) { return nil, nil }})
			},
			"redrives of Config.RedriveLadder": func(cfg *Config) { cfg.RedriveLadder = []time.Duration{time.Hour} },
			"looks of loops": func(cfg *Config) {
				cfg.Registry.Aggregates[0].Look = func(context.Context) ([]Command, error) { return nil, nil }
			},
		} {
			for _, asked := range []int{0, 1, 4} {
				var out strings.Builder
				cfg := closeConfig(store)
				cfg.DB, cfg.TimerConcurrency, cfg.Logger = timerPool(t, store, 40), asked, slog.New(slog.NewTextHandler(&out, nil))
				with(&cfg)
				plan, err := openResourceTest(t, cfg).planPool(t.Context(), len(cfg.RedriveLadder) > 0)
				if err != nil {
					t.Fatal(err)
				}
				if want := max(1, asked); plan.timers != want {
					t.Errorf("%q, TimerConcurrency %d: %d timers, want %d", what, asked, plan.timers, want)
				}
				tops := 0
				if what != "" && asked > 1 && store.Postgres() {
					tops = 1
				}
				if n := strings.Count(out.String(), "comes on top"); n != tops || n > 0 && !strings.Contains(out.String(), fmt.Sprintf("outside=%q add_for_each=2", what)) {
					t.Errorf("%q, TimerConcurrency %d: logged %s", what, asked, out.String())
				}
			}
		}
	})
}
