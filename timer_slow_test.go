package loom

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/faultschedule"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

// The timers of these tests are on a simulated clock. Whatever blocks is held
// at a closeGate, and the clock moves on meanwhile (timerBlock).

const timerTestPoll = time.Minute

var timerTestStart = time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)

func timerBlock(ctx context.Context, clock *faultschedule.Clock, g *closeGate) {
	defer clock.Park(ctx, false)()
	g.wait()
}

// timerNote is a command whose Validate runs a function of the test's own. It
// is called for each attempt before the transaction begins, so that one which
// blocks there does not keep SQLite's only writer.
type timerNote struct {
	CommandBase
	Name string

	validate func(id uuid.UUID, name string) error // of the build that decodes it, instead of timerNotes
}

func (*timerNote) LoomCommand() string { return "NoteTimer" }

var timerNotes sync.Map // by instance: func(name string) error

func (c *timerNote) Validate() error {
	if c.validate != nil {
		return c.validate(c.AggregateID, c.Name)
	}
	if f, ok := timerNotes.Load(c.AggregateID); ok {
		return f.(func(string) error)(c.Name)
	}
	return nil
}

func timerNoteTo(t testing.TB, f func(name string) error) func(name string) Command {
	id := uuid.New()
	timerNotes.Store(id, f)
	t.Cleanup(func() { timerNotes.Delete(id) })
	return func(name string) Command {
		return &timerNote{CommandBase: CommandBase{Namespace: "ns", AggregateID: id}, Name: name}
	}
}

func timerConfig(store e2e.ResourceStore) Config {
	cfg := closeConfig(store)
	agg := cfg.Registry.Aggregates[0]
	agg.Commands = append(agg.Commands, &CommandDef{
		Name: "NoteTimer", New: func() Command { return &timerNote{} }, Emits: []string{"LeaseNoted"},
		Handle: func(context.Context, AggregateState, Command) ([]any, error) { return []any{&intentEvent{}}, nil },
	})
	return cfg
}

// timerPool is a pool of a client's own, as another process has.
func timerPool(t testing.TB, store e2e.ResourceStore, conns int32) *pgxpool.Pool {
	t.Helper()
	if !store.Postgres() {
		return nil
	}
	cfg := store.DB.Config()
	cfg.MaxConns = conns
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// openTimerTest opens a migrated client on the clock. Another one on the same
// store is another instance.
func openTimerTest(t *testing.T, cfg Config, clock *faultschedule.Clock) *Client {
	t.Helper()
	c, err := newSimulatedClient(cfg, clock)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Migrate(context.WithValue(t.Context(), workflowMigrationKey{}, true)); err != nil {
		t.Fatal(err)
	}
	return c
}

// startTimerTest starts c and closes it with the test, after every gate.
func startTimerTest(t *testing.T, c *Client) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := c.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	if err := c.Start(context.Background(), timerTestPoll); err != nil {
		t.Fatal(err)
	}
}

func timerAdvance(t *testing.T, clock *faultschedule.Clock, d time.Duration) {
	t.Helper()
	if err := clock.Advance(d); err != nil {
		t.Fatal(err)
	}
}

func timerSchedule(t *testing.T, c *Client, cmd Command, at time.Time, key string) {
	t.Helper()
	if err := c.Schedule(t.Context(), WithKey(At(cmd, at), key)); err != nil {
		t.Fatal(err)
	}
}

// A call that hangs, of Client.Every or of a command, holds up no function,
// command or durable retry that is due with it or comes due later.
func TestASlowTimerDoesNotDelayOthers(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		clock := faultschedule.NewClock(timerTestStart)
		slow, slowCommand := newCloseGate(t), newCloseGate(t)
		var calls, retries atomic.Int64
		evt := &Event{Service: "Lease", Namespace: "ns", AggregateType: "Lease", AggregateID: uuid.New(), GlobalSeq: 1000,
			Version: 1, Type: "LeaseNoted", SchemaVersion: 1, Data: &intentEvent{}}
		cfg := timerConfig(store)
		cfg.TimerConcurrency = 4
		react := &ReactorDef{Name: "react", Events: []string{"LeaseNoted"}, Retry: &RetryPolicy{Max: 3, Min: time.Second, MaxBackoff: time.Second},
			React: func(_ context.Context, got *Event) ([]Command, error) {
				if got.AggregateID == evt.AggregateID {
					retries.Add(1)
				}
				return nil, nil
			}}
		cfg.Registry.Processes = []*ReactorDef{react}
		c := openTimerTest(t, cfg, clock)
		var slowCalls atomic.Int64
		if err := errors.Join(
			c.Every("a slow one", time.Second, func(ctx context.Context) error {
				slowCalls.Add(1)
				timerBlock(ctx, clock, slow)
				return nil
			}),
			c.Every("another", timerTestPoll, func(context.Context) error { calls.Add(1); return nil }),
		); err != nil {
			t.Fatal(err)
		}
		startTimerTest(t, c)
		t.Cleanup(slowCommand.release) // the gates open before the client is closed
		t.Cleanup(slow.release)
		slow.reached(t, "the slow function")
		eventually(t, "the other function, which was due with it", func() bool { return calls.Load() == 1 })

		// What comes due while it hangs is found by later polls.
		var noted atomic.Int64
		note := timerNoteTo(t, func(string) error { noted.Add(1); return nil })
		timerSchedule(t, c, note("one"), clock.Now().Add(90*time.Second), "one")
		if err := c.exhausted(t.Context(), "process:react", react, evt, errors.New("scripted"), 3); err != nil {
			t.Fatal(err)
		}
		timerAdvance(t, clock, 2*timerTestPoll)
		eventually(t, "the command", func() bool { return noted.Load() == 1 })
		eventually(t, "the durable retry", func() bool { return retries.Load() == 1 })
		eventually(t, "the other function again", func() bool { return calls.Load() >= 2 })

		// A command that hangs before its transaction is no different.
		held := timerNoteTo(t, func(string) error { slowCommand.wait(); return nil })
		timerSchedule(t, c, held("held"), clock.Now(), "held")
		// Its goroutine has no way to park, so the clock is not stepped here:
		// the step that starts it ends only once it is released.
		stepped := make(chan error, 1)
		go func() { stepped <- clock.Advance(timerTestPoll) }()
		slowCommand.reached(t, "the slow command")
		before := calls.Load()
		slowCommand.release()
		if err := <-stepped; err != nil {
			t.Fatal(err)
		}
		eventually(t, "the slow command to be spent", func() bool {
			return countResource(t, c, `SELECT count(*) FROM loom_timers WHERE key='held'`) == 0
		})
		timerAdvance(t, clock, 3*timerTestPoll)
		eventually(t, "the other function after it", func() bool { return calls.Load() > before })
		if n := slowCalls.Load(); n != 1 || slow.left.Load() {
			t.Fatalf("the slow function was called %d times, want one call that still hangs", n)
		}
	})
}

// A row that waits for a slot is not claimed. However long that takes, its
// lease has not run out when it starts, so nobody has fired it meanwhile, or
// one that has leaves nothing to fire again.
func TestAClaimedTimerCanStartAtOnce(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, another := range []bool{false, true} {
			name := map[bool]string{false: "alone", true: "another instance takes it"}[another]
			t.Run(name, func(t *testing.T) {
				store := store.Another(t)
				clock := faultschedule.NewClock(timerTestStart)
				slow := newCloseGate(t)
				var waited atomic.Int64
				open := func(first func(context.Context) error) *Client {
					cfg := timerConfig(store)
					cfg.DB = timerPool(t, store, 4)
					cfg.TimerConcurrency = 1
					c := openTimerTest(t, cfg, clock)
					if err := errors.Join(c.Every("a first", 1000*time.Hour, first),
						c.Every("b waits", 1000*time.Hour, func(context.Context) error { waited.Add(1); return nil })); err != nil {
						t.Fatal(err)
					}
					startTimerTest(t, c)
					t.Cleanup(slow.release)
					return c
				}
				c := open(func(ctx context.Context) error { timerBlock(ctx, clock, slow); return nil })
				slow.reached(t, "the first")
				timerAdvance(t, clock, 2*timerLease)
				if waited.Load() != 0 {
					t.Fatal("fired without a slot")
				}
				if another {
					open(func(context.Context) error { return nil })
					eventually(t, "the other instance to fire it", func() bool { return waited.Load() > 0 })
				} else {
					var at time.Time
					if err := c.db.QueryRow(t.Context(), `SELECT fire_at FROM loom_timers WHERE key='loom:schedule:b waits'`).Scan(&at); err != nil {
						t.Fatal(err)
					}
					if !at.Equal(timerTestStart) {
						t.Errorf("due at %s, was moved to %s without being started", timerTestStart, at)
					}
				}
				slow.release()
				eventually(t, "both to have fired", func() bool {
					return countResource(t, c, `SELECT count(*) FROM loom_timers WHERE fire_at > $1`, clock.Now().Add(100*time.Hour)) == 2
				})
				timerAdvance(t, clock, 3*timerLease)
				if n := waited.Load(); n != 1 {
					t.Fatalf("fired %d times, want once", n)
				}
			})
		}
	})
}
