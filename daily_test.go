package loom

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/faultschedule"
)

// g59Ticks is the TickTime of each call, whichever replica made it.
type g59Ticks struct {
	mu   sync.Mutex
	at   []time.Time
	fail error
}

func (k *g59Ticks) call(ctx context.Context) error {
	at, ok := TickTime(ctx)
	if !ok {
		return errors.New("no tick time")
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	k.at = append(k.at, at)
	return k.fail
}

func (k *g59Ticks) want(t *testing.T, want ...time.Time) {
	t.Helper()
	k.mu.Lock()
	defer k.mu.Unlock()
	if !slices.EqualFunc(k.at, want, time.Time.Equal) {
		t.Fatalf("ticks = %v, want %v", k.at, want)
	}
}

// A daily schedule is due at its UTC time of day, once for all replicas, and
// tells its function or its command's handler which time that was.
func TestProductGapG59(t *testing.T) {
	deployed := time.Date(2026, 3, 4, 14, 30, 5, 678_901_000, time.UTC)
	midnight := func(day int) time.Time { return time.Date(2026, 3, day, 0, 0, 0, 0, time.UTC) }

	e2e.ResourceStores(t, func(t *testing.T, base e2e.ResourceStore) {
		type fixture struct {
			clock    *faultschedule.Clock
			replicas []*Client
			ticks    *g59Ticks
		}
		// replica is one more client of the service. declare gives it its schedule.
		replica := func(t *testing.T, store e2e.ResourceStore, clock *faultschedule.Clock, declare func(*Client)) *Client {
			t.Helper()
			c, _, closeStore, err := newWorkflowTestClient(Config{
				DB: store.DB, SQLitePath: store.SQLitePath, Registry: snapshotDispatchRegistry(0), Generation: -1,
			}, clock)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = closeStore() })
			declare(c)
			if err := c.Migrate(t.Context()); err != nil {
				t.Fatal(err)
			}
			if err := c.ensureSchedules(t.Context()); err != nil {
				t.Fatal(err)
			}
			return c
		}
		daily := func(t *testing.T, at time.Duration, ticks *g59Ticks) func(*Client) {
			return func(c *Client) {
				if err := c.Daily("close", at, ticks.call); err != nil {
					t.Fatal(err)
				}
			}
		}
		command := func(ticks *g59Ticks) func(*Client) {
			return func(c *Client) {
				note := c.reg.Aggregates[0].Commands[0]
				handle := note.Handle
				note.Handle = func(ctx context.Context, state AggregateState, cmd Command) ([]any, error) {
					if err := ticks.call(ctx); err != nil {
						return nil, err
					}
					return handle(ctx, state, cmd)
				}
				c.reg.Schedules = []*ScheduleDef{{
					Name: "close", Every: 24 * time.Hour, Daily: true, Command: "Note",
					New: func() Command { return &plannedCmd{CommandBase: ScheduleTarget("s", "close", "ns", "")} },
				}}
			}
		}
		open := func(t *testing.T, declare func(*testing.T, *g59Ticks) func(*Client)) fixture {
			t.Helper()
			f := fixture{clock: faultschedule.New(1, deployed).Clock(), ticks: &g59Ticks{}}
			store := base.Another(t)
			for range 3 {
				f.replicas = append(f.replicas, replica(t, store, f.clock, declare(t, f.ticks)))
			}
			return f
		}
		function := func(t *testing.T, ticks *g59Ticks) func(*Client) { return daily(t, 0, ticks) }
		to := func(t *testing.T, f fixture, at time.Time) {
			t.Helper()
			if err := f.clock.Advance(at.Sub(f.clock.Now())); err != nil {
				t.Fatal(err)
			}
		}
		// poll has every replica do what its timer runner does, all at once.
		poll := func(t *testing.T, f fixture) {
			t.Helper()
			var wg sync.WaitGroup
			for _, c := range f.replicas {
				wg.Add(1)
				go func() {
					defer wg.Done()
					if err := c.ensureSchedules(t.Context()); err != nil {
						t.Error(err)
					}
					if _, err := c.fireDueTimers(t.Context(), 50); err != nil {
						t.Error(err)
					}
				}()
			}
			wg.Wait()
		}
		next := func(t *testing.T, c *Client, want time.Time) {
			t.Helper()
			st, err := c.schedules(t.Context())
			if err != nil || len(st) != 1 || st[0].NextAt == nil || !st[0].NextAt.Equal(want) {
				t.Fatalf("schedules = %+v (%v), want next at %s", st, err, want)
			}
		}

		for name, declare := range map[string]func(*testing.T, *g59Ticks) func(*Client){
			"function": function,
			"command":  func(_ *testing.T, ticks *g59Ticks) func(*Client) { return command(ticks) },
		} {
			t.Run(name+" is ticked once a target", func(t *testing.T) {
				f := open(t, declare)
				next(t, f.replicas[0], midnight(5)) // deployed mid-day
				poll(t, f)
				to(t, f, midnight(5).Add(-time.Microsecond))
				poll(t, f)
				f.ticks.want(t)

				to(t, f, midnight(5).Add(3*time.Hour+7*time.Second)) // late
				poll(t, f)
				poll(t, f)
				f.ticks.want(t, midnight(5))
				next(t, f.replicas[0], midnight(6))

				f.ticks.fail = errors.New("refused") // a failure does not move it either
				to(t, f, midnight(6))
				poll(t, f)
				f.ticks.fail = nil
				attempts := []time.Time{midnight(5), midnight(6)}
				if name == "command" { // a timer's command has three attempts
					attempts = append(attempts, midnight(6), midnight(6))
				}
				f.ticks.want(t, attempts...)
				to(t, f, midnight(7).Add(time.Minute))
				poll(t, f)
				f.ticks.want(t, append(attempts, midnight(7))...)
				next(t, f.replicas[0], midnight(8))
			})
		}

		t.Run("a dead replica's tick keeps its time", func(t *testing.T) {
			f := open(t, function)
			slow, other := f.replicas[0], f.replicas[1]
			// the lease ends after the next midnight
			to(t, f, midnight(6).Add(-2*time.Minute))
			batch, err := slow.claimDueTimers(t.Context(), 50)
			if err != nil || len(batch) != 1 {
				t.Fatalf("claimed %d, %v", len(batch), err)
			}
			to(t, f, midnight(6).Add(4*time.Minute))
			if err := other.ensureSchedules(t.Context()); err != nil {
				t.Fatal(err)
			}
			if n, err := other.fireDueTimers(t.Context(), 50); n != 1 || err != nil {
				t.Fatalf("fired %d, %v", n, err)
			}
			f.ticks.want(t, midnight(5))
			// it was only delayed, and comes to its claim now
			if err := slow.fireClaimed(t.Context(), batch[0]); err != nil {
				t.Fatal(err)
			}
			f.ticks.want(t, midnight(5))
			poll(t, f)
			f.ticks.want(t, midnight(5), midnight(6))
			next(t, slow, midnight(7))
		})

		t.Run("work longer than the lease stays claimed", func(t *testing.T) {
			f := open(t, function)
			to(t, f, midnight(5))
			batch, err := f.replicas[0].claimDueTimers(t.Context(), 50)
			if err != nil || len(batch) != 1 {
				t.Fatalf("claimed %d, %v", len(batch), err)
			}
			held, work, release, err := f.replicas[0].holdTick(t.Context(), batch[0], 5*time.Millisecond)
			if err != nil || !held {
				t.Fatalf("held = %v, %v", held, err)
			}
			for range 3 {
				if err := f.clock.Advance(timerLease - time.Second); err != nil {
					t.Fatal(err)
				}
				for until := time.Now().Add(20 * time.Second); ; time.Sleep(5 * time.Millisecond) {
					st, err := f.replicas[1].schedules(t.Context())
					if err != nil {
						t.Fatal(err)
					}
					if st[0].NextAt.Equal(f.clock.Now().Add(timerLease)) {
						break
					}
					if time.Now().After(until) {
						t.Fatal("the claim was not renewed")
					}
				}
				if n, err := f.replicas[1].fireDueTimers(t.Context(), 50); n != 0 || err != nil {
					t.Fatalf("another replica fired %d, %v", n, err)
				}
			}
			if work.Err() != nil {
				t.Fatal("the work was cancelled")
			}
			release()
			f.ticks.want(t)
		})

		t.Run("a shutdown hands the tick on", func(t *testing.T) {
			f := open(t, function)
			ctx, stop := context.WithCancel(t.Context())
			f.replicas[0].every[0].Run = func(ctx context.Context) error { stop(); <-ctx.Done(); return ctx.Err() }
			to(t, f, midnight(5).Add(time.Hour))
			if _, err := f.replicas[0].fireDueTimers(ctx, 50); !errors.Is(err, context.Canceled) {
				t.Fatalf("err = %v", err)
			}
			if n, err := f.replicas[1].fireDueTimers(t.Context(), 50); n != 1 || err != nil {
				t.Fatalf("fired %d, %v", n, err)
			}
			f.ticks.want(t, midnight(5))
		})

		t.Run("missed days are each ticked", func(t *testing.T) {
			f := open(t, function)
			to(t, f, midnight(7).Add(9*time.Hour))
			for range 5 {
				if _, err := f.replicas[0].fireDueTimers(t.Context(), 50); err != nil {
					t.Fatal(err)
				}
			}
			f.ticks.want(t, midnight(5), midnight(6), midnight(7))
			next(t, f.replicas[0], midnight(8))
		})

		t.Run("a new time of day", func(t *testing.T) {
			clock, ticks, store := faultschedule.New(1, deployed).Clock(), &g59Ticks{}, base.Another(t)
			c := replica(t, store, clock, func(c *Client) {
				if err := c.Every("close", time.Hour, ticks.call); err != nil {
					t.Fatal(err)
				}
			})
			if n, err := c.fireDueTimers(t.Context(), 50); n != 1 || err != nil {
				t.Fatalf("fired %d, %v", n, err)
			}
			ticks.want(t, deployed.Truncate(time.Microsecond)) // an interval's tick has its time too
			c = replica(t, store, clock, daily(t, 0, ticks))
			next(t, c, midnight(5))
			c = replica(t, store, clock, daily(t, 18*time.Hour, ticks))
			next(t, c, midnight(4).Add(18*time.Hour))
			st, _ := c.schedules(t.Context())
			if st[0].DailyAt != "18:00:00" || st[0].Every != 86400 {
				t.Fatalf("status = %+v", st[0])
			}
		})

		// The real clock and runners, on every replica the store may have.
		t.Run("started", func(t *testing.T) {
			store, ticks := base.Another(t), &g59Ticks{}
			target := time.Now().UTC().Add(3 * time.Second).Truncate(time.Millisecond)
			replicas := 1
			if store.Postgres() {
				replicas = 3
			}
			for i := range replicas {
				c := openResourceTest(t, Config{
					DB: store.DB, SQLitePath: store.SQLitePath, Registry: snapshotDispatchRegistry(0), Generation: -1,
				})
				daily(t, target.Sub(target.Truncate(24*time.Hour)), ticks)(c)
				if i == 0 {
					if err := c.Migrate(t.Context()); err != nil {
						t.Fatal(err)
					}
				}
				if err := c.Start(t.Context(), 50*time.Millisecond); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
					defer cancel()
					_ = c.Close(ctx)
				})
			}
			time.Sleep(time.Until(target.Add(1500 * time.Millisecond)))
			ticks.want(t, target)
		})
	})

	t.Run("declared", func(t *testing.T) {
		c := &Client{reg: &Registry{}}
		fn := func(context.Context) error { return nil }
		for _, at := range []time.Duration{-1, 24 * time.Hour, time.Nanosecond} {
			if c.Daily("x", at, fn) == nil {
				t.Errorf("Daily took %s", at)
			}
		}
		if c.Daily("", 0, fn) == nil || c.Daily("x", 0, nil) == nil {
			t.Error("Daily took no name or no function")
		}
		if err := c.Daily("x", 0, fn); err != nil {
			t.Error(err)
		}
		if c.Every("x", time.Hour, fn) == nil || c.Daily("x", 0, fn) == nil {
			t.Error("a name was taken twice")
		}
		if _, ok := TickTime(t.Context()); ok {
			t.Error("a tick time outside a tick")
		}
	})
}
