package loom

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/google/uuid"
)

// poolSizes runs test for each size of pool from the least that Start accepts up to 11, for a
// client without processes, with one, and with more than any of these pools lets react at once. It
// has nothing set, so one timer fires, and once more a TimerConcurrency of 8 where that lets more than one fire.
func poolSizes(t *testing.T, store e2e.ResourceStore, processes []int, test func(t *testing.T, own e2e.ResourceStore, cfg *Config, conns, processes int)) {
	for _, processes := range processes {
		least := 4 // LISTEN, the process lease, a timer, and one for a reaction or to work with
		if processes == 0 {
			least = 3
		}
		for conns := least; conns <= 11; conns++ {
			steps := min(processes, max(2, conns/2))
			for _, timers := range []int{0, 8} {
				if timers > 0 && conns < least-2+2*(steps+2)+1 {
					continue // one fires all the same
				}
				t.Run(fmt.Sprintf("MaxConns %d, %d processes, TimerConcurrency %d", conns, processes, timers), func(t *testing.T) {
					t.Parallel()
					own := store.Another(t)
					cfg := closeConfig(own)
					cfg.DB, cfg.TimerConcurrency = timerPool(t, own, int32(conns)), timers
					test(t, own, &cfg, conns, processes)
				})
			}
		}
	}
}

// poolRun starts a client and waits until done, or fails with who has the connections.
func poolRun(t *testing.T, c *Client, done func() bool) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer func() { // canceled on every way out, or a pool that is stuck would never close
		cancel()
		if err := c.Close(context.Background()); err != nil {
			t.Error(err)
		}
	}()
	if err := c.Start(ctx, closePoll); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(20 * time.Second); !done(); {
		if time.Now().After(deadline) {
			conns := "SQLite"
			if c.pool != nil {
				conns = fmt.Sprintf("%d of %d connections", c.pool.Stat().AcquiredConns(), c.pool.Config().MaxConns)
			}
			t.Fatalf("they wait for ever: %s, %d of %d timers and %d of %d reactions are under way", conns,
				len(c.shares.timers), cap(c.shares.timers), len(c.shares.steps), cap(c.shares.steps))
		}
		_ = pollClose(ctx, "")
	}
}

// TestATimerAndAReactionMayWaitForEachOther has functions and commands of timers wait until a
// reaction has begun, as many as fire at once, and reactions until a timer has fired, as many as
// react at once. In v0.223.0 either ended on each of these pools, since neither took anything from the other.
func TestATimerAndAReactionMayWaitForEachOther(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if !store.Postgres() {
			return // Loom opens the connections there, as many as it needs
		}
		poolSizes(t, store, []int{1, 8}, func(t *testing.T, own e2e.ResourceStore, cfg *Config, conns, processes int) {
			for _, waits := range []string{"timers", "reactions"} {
				var reacted, fired, ended atomic.Int64
				reg := closeConfig(own).Registry
				cfg := *cfg
				cfg.Registry = reg
				if waits == "reactions" {
					cfg.DB = timerPool(t, own, int32(conns))
				}
				until := func(ctx context.Context, n *atomic.Int64) error {
					for n.Load() == 0 {
						if err := pollClose(ctx, "the other"); err != nil {
							return err
						}
					}
					ended.Add(1)
					return nil
				}
				reg.Aggregates[0].Commands = append(reg.Aggregates[0].Commands, &CommandDef{
					Name: "ReadLease", New: func() Command { return &sharedCommand{} },
					Handle: func(ctx context.Context, _ AggregateState, _ Command) ([]any, error) {
						fired.Add(1)
						if waits == "timers" {
							return nil, until(ctx, &reacted)
						}
						return nil, nil
					},
				})
				for i := range processes {
					reg.Processes = append(reg.Processes, &ReactorDef{Name: fmt.Sprint(waits, i), Events: []string{"LeaseNoted"}, From: FromOrigin,
						React: func(ctx context.Context, _ *Event) ([]Command, error) {
							reacted.Add(1)
							if waits == "reactions" {
								return nil, until(ctx, &fired)
							}
							return nil, nil
						}})
				}
				c := openCloseTest(t, cfg)
				seed := openResourceTest(t, func() Config { s := closeConfig(own); s.Registry = reg; return s }()) // with connections of its own
				plan, err := c.planPool(t.Context(), true)
				if err != nil {
					t.Fatal(err)
				}
				due := func() error { return seed.Schedule(context.Background(), At(sharedRead(), nowUTC().Add(-time.Hour))) }
				note := func() error { return seed.Dispatch(context.Background(), noteLease()) }
				want := int64(processes)
				if waits == "timers" {
					want = int64(2 * plan.timers)
					for i := range plan.timers {
						if err := c.Every(fmt.Sprint("waits ", i), time.Hour, func(ctx context.Context) error { fired.Add(1); return until(ctx, &reacted) }); err != nil {
							t.Fatal(err)
						}
						if err := due(); err != nil {
							t.Fatal(err)
						}
					}
				}
				first, second := note, due // what waits comes first, and then what it waits for
				if waits == "timers" {
					first, second = func() error { return nil }, note
				}
				var begins, follows sync.Once
				poolRun(t, c, func() bool {
					begins.Do(func() {
						if err := first(); err != nil {
							t.Error(err)
						}
					})
					if waits == "timers" && fired.Load() >= int64(plan.timers) || waits == "reactions" && reacted.Load() >= int64(plan.steps) {
						follows.Do(func() {
							if err := second(); err != nil {
								t.Error(err)
							}
						})
					}
					return ended.Load() >= want
				})
			}
		})
	})
}

// TestAReactionMayWaitForAnother has a reaction wait for a function of Client.Every, which waits for the
// reaction of another process. In v0.223.0 two processes react at once on every pool, so it ends whatever TimerConcurrency says.
func TestAReactionMayWaitForAnother(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, conns := range []int32{4, 6, 8, 10} {
			for _, timers := range []int{0, 2, 8} {
				if !store.Postgres() && conns != 4 {
					continue // Loom opens the connections there
				}
				t.Run(fmt.Sprintf("MaxConns %d, TimerConcurrency %d", conns, timers), func(t *testing.T) {
					t.Parallel()
					own := store.Another(t)
					waits, other, fired := make(chan struct{}), make(chan struct{}), make(chan struct{})
					var ended atomic.Bool
					until := func(ctx context.Context, is chan struct{}) error {
						select {
						case <-is:
							return nil
						case <-ctx.Done():
							return ctx.Err()
						}
					}
					cfg := sharedConfig(own, 5, new(*Client), new(atomic.Int64))
					cfg.TimerConcurrency = timers
					if own.Postgres() {
						cfg.DB = timerPool(t, own, conns)
					}
					// Its event comes once the first process waits.
					cfg.Registry.Aggregates[0].Commands[1].Handle = func(context.Context, AggregateState, Command) ([]any, error) { return []any{&sharedEvent{}}, nil }
					for i, p := range cfg.Registry.Processes {
						p.React = func(context.Context, *Event) ([]Command, error) { return nil, nil }
						switch i {
						case 0:
							p.React = func(ctx context.Context, _ *Event) ([]Command, error) {
								close(waits)
								err := until(ctx, fired)
								ended.Store(err == nil)
								return nil, err
							}
						case 1:
							p.Events = []string{"LeaseRead"}
							p.React = func(context.Context, *Event) ([]Command, error) { close(other); return nil, nil }
						}
					}
					c := openCloseTest(t, cfg)
					if err := c.Every("between them", time.Hour, func(ctx context.Context) error {
						err := until(ctx, other)
						if err == nil {
							close(fired)
						}
						return err
					}); err != nil {
						t.Fatal(err)
					}
					seedCfg := closeConfig(own)
					seedCfg.Registry = cfg.Registry
					seed := openResourceTest(t, seedCfg) // with connections of its own
					if err := seed.Dispatch(t.Context(), noteLease()); err != nil {
						t.Fatal(err)
					}
					var follows sync.Once
					poolRun(t, c, func() bool {
						select {
						case <-waits:
							follows.Do(func() {
								if err := seed.Dispatch(context.Background(), sharedRead()); err != nil {
									t.Error(err)
								}
							})
						default:
						}
						return ended.Load()
					})
				})
			}
		}
	})
}

// TestFunctionsCannotDeadlockThePool has as many Client.Every functions at once as fire. All
// but one have a transaction of their own, and dispatch a command that cancels a timer. The other has canceled the
// same one, and the next command of its unit of work reads through the client. So the first ones each hold two
// connections and wait for a row that is free only once the last one has had another. In v0.223.0 they ran
// one after the other. Where processes react as well, each of them has a transaction of its own too, and dispatches the
// same. The one with the lock has its own as well where more than one timer fires. So the least pools with two timers, 6 without processes,
// 9 with one and 11 with two, are used to the last connection.
func TestFunctionsCannotDeadlockThePool(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if !store.Postgres() {
			return // a function has no way to the connections that Loom opens
		}
		poolSizes(t, store, []int{0, 1, 2, 8}, func(t *testing.T, own e2e.ResourceStore, cfg *Config, conns, processes int) {
			var c *Client
			var holding, reacting, ended atomic.Int64
			var timers, steps int64
			locked := make(chan struct{})
			canceled := WithKey(CancelTimer(sharedRead()), "one")
			reg := cfg.Registry
			reg.Aggregates[0].Commands = append(reg.Aggregates[0].Commands, &CommandDef{
				Name: "ReadLease", New: func() Command { return &sharedCommand{} },
				Handle: func(ctx context.Context, _ AggregateState, cmd Command) ([]any, error) {
					ns, id := cmd.CommandTarget()
					if ns != "reacts" {
						close(locked)
					}
					// All have what they hold, and then a moment to come to the row.
					for i := 0; i < 50 || holding.Load() < timers-1 || reacting.Load() < steps; i++ {
						if err := pollClose(ctx, "the others"); err != nil {
							return nil, err
						}
					}
					_, _, err := c.Load(ctx, "Lease", ns, id)
					return nil, err
				},
			})
			for i := range processes {
				reg.Processes = append(reg.Processes, &ReactorDef{Name: fmt.Sprint("reacts", i), Events: []string{"LeaseNoted"}, From: FromOrigin,
					React: func(ctx context.Context, _ *Event) ([]Command, error) {
						if steps == 0 {
							return nil, nil
						}
						tx, err := c.pool.Begin(ctx)
						if err != nil {
							return nil, err
						}
						defer tx.Rollback(context.Background())
						reacting.Add(1)
						select {
						case <-locked:
						case <-ctx.Done():
							return nil, ctx.Err()
						}
						return nil, c.Dispatch(ctx, canceled, &sharedCommand{CommandBase{Namespace: "reacts", AggregateID: uuid.New()}})
					}})
			}
			c = openCloseTest(t, *cfg)
			plan, err := c.planPool(t.Context(), processes > 0)
			if err != nil {
				t.Fatal(err)
			}
			timers = int64(plan.timers)
			if plan.timers > 1 { // else the reactions and one timer can take all, as in v0.223.0 (docs/cloud-run.md)
				steps = int64(plan.steps)
			}
			if err := c.Every("cancels first", time.Hour, func(ctx context.Context) error {
				if timers > 1 { // alone it could take all of a small pool, as in v0.223.0
					tx, err := c.pool.Begin(ctx)
					if err != nil {
						return err
					}
					defer tx.Rollback(context.Background())
				}
				if err := c.Dispatch(ctx, canceled, sharedRead()); err != nil {
					return err
				}
				ended.Add(1)
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			functions := max(2, plan.timers)
			for i := range functions - 1 {
				if err := c.Every(fmt.Sprint("holds ", i), time.Hour, func(ctx context.Context) error {
					tx, err := c.pool.Begin(ctx)
					if err != nil {
						return err
					}
					defer tx.Rollback(context.Background())
					holding.Add(1)
					if timers > 1 {
						select {
						case <-locked:
						case <-ctx.Done():
							return ctx.Err()
						}
					}
					if err := c.Dispatch(ctx, canceled); err != nil {
						return err
					}
					ended.Add(1)
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			}
			if err := c.Schedule(t.Context(), WithKey(After(sharedRead(), time.Hour), "one")); err != nil {
				t.Fatal(err)
			}
			if steps > 0 {
				if err := c.Dispatch(t.Context(), noteLease()); err != nil {
					t.Fatal(err)
				}
			}
			poolRun(t, c, func() bool { return ended.Load() == int64(functions) })
			if letters, err := openResourceTest(t, closeConfig(own)).DeadLetters(t.Context(), 0); err != nil && !errors.Is(err, context.Canceled) || len(letters) > 0 {
				t.Errorf("%+v, %v", letters, err)
			}
		})
	})
}

// failingSchedules fails the last statement of ensureSchedules, unless its first came once a row was
// locked. So the schedules are due to be written again at each poll until then, and not after a minute.
type failingSchedules struct {
	Storage
	first   string // the key that is written first
	locked  chan struct{}
	after   bool // the writing under way began after that
	written atomic.Int64
}

func (s *failingSchedules) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	if strings.Contains(sql, "INSERT INTO loom_timers") && args[2] == s.first {
		select {
		case <-s.locked:
			s.after = true
		default:
		}
	}
	tag, err := s.Storage.Exec(ctx, sql, args...)
	if err == nil && strings.Contains(sql, "NOT (key = ANY($3))") {
		if !s.after {
			return tag, errors.New("not yet")
		}
		s.written.Add(1)
	}
	return tag, err
}

// TestWritingTheSchedulesCannotDeadlockThePool has a Client.Every function cancel the timer of another
// schedule in a unit of work whose next command reads through the client, while the schedules are due to be
// written. Writing them needs a connection, and waits for that row. In v0.223.0 it took turns with the
// timers. On a pool of 3, LISTEN and the function leave one connection, for the read. Where more timers fire,
// the other functions and the reactions have two each and wait for the row as well.
func TestWritingTheSchedulesCannotDeadlockThePool(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if !store.Postgres() {
			return // it locks no rows, and whoever waits for its one writer gives up after 5 s
		}
		poolSizes(t, store, []int{0, 1, 2}, func(t *testing.T, own e2e.ResourceStore, cfg *Config, conns, processes int) {
			var c *Client
			var holding, reacting, ended atomic.Int64
			var timers, steps int64
			const canceled = "canceled"
			schedules := &failingSchedules{first: scheduleKeyPrefix + canceled, locked: make(chan struct{})}
			cancels := func() Command { return WithKey(CancelTimer(sharedRead()), schedules.first) }
			// waits has a transaction of its own, and waits for the row in another.
			waits := func(ctx context.Context, begun *atomic.Int64) error {
				tx, err := c.pool.Begin(ctx)
				if err != nil {
					return err
				}
				defer tx.Rollback(context.Background())
				begun.Add(1)
				select {
				case <-schedules.locked:
				case <-ctx.Done():
					return ctx.Err()
				}
				return c.Dispatch(ctx, cancels())
			}
			reg := cfg.Registry
			reg.Aggregates[0].Commands = append(reg.Aggregates[0].Commands, &CommandDef{
				Name: "ReadLease", New: func() Command { return &sharedCommand{} },
				Handle: func(ctx context.Context, _ AggregateState, cmd Command) ([]any, error) {
					close(schedules.locked)
					// All have what they hold, and then a moment to come to the row, over many polls.
					for i := 0; i < 50 || holding.Load() < timers-1 || reacting.Load() < steps; i++ {
						if err := pollClose(ctx, "the others"); err != nil {
							return nil, err
						}
					}
					ns, id := cmd.CommandTarget()
					_, _, err := c.Load(ctx, "Lease", ns, id)
					return nil, err
				},
			})
			for i := range processes {
				reg.Processes = append(reg.Processes, &ReactorDef{Name: fmt.Sprint("reacts", i), Events: []string{"LeaseNoted"}, From: FromOrigin,
					React: func(ctx context.Context, _ *Event) ([]Command, error) { return nil, waits(ctx, &reacting) }})
			}
			c = openCloseTest(t, *cfg)
			schedules.Storage = c.db
			c.db = schedules
			plan, err := c.planPool(t.Context(), processes > 0)
			if err != nil {
				t.Fatal(err)
			}
			timers = int64(plan.timers)
			if err := c.Every(canceled, time.Hour, func(context.Context) error { return nil }); err != nil {
				t.Fatal(err)
			}
			if err := c.Every("cancels", time.Hour, func(ctx context.Context) error {
				if timers > 1 { // alone it could take all of a small pool, as in v0.223.0
					tx, err := c.pool.Begin(ctx)
					if err != nil {
						return err
					}
					defer tx.Rollback(context.Background())
				}
				err := c.Dispatch(ctx, cancels(), sharedRead())
				if err == nil {
					ended.Add(1)
				}
				return err
			}); err != nil {
				t.Fatal(err)
			}
			for i := range timers - 1 {
				if err := c.Every(fmt.Sprint("holds ", i), time.Hour, func(ctx context.Context) error {
					err := waits(ctx, &holding)
					if err == nil {
						ended.Add(1)
					}
					return err
				}); err != nil {
					t.Fatal(err)
				}
			}
			// It is not due before it was canceled, so it takes no place from the others.
			if err := c.Schedule(t.Context(), WithKey(After(sharedRead(), 30*time.Minute), schedules.first)); err != nil {
				t.Fatal(err)
			}
			if plan.timers > 1 && processes > 0 { // else the reactions and one timer can take all, as in v0.223.0 (docs/cloud-run.md)
				steps = int64(plan.steps)
				if err := c.Dispatch(t.Context(), noteLease()); err != nil {
					t.Fatal(err)
				}
			}
			poolRun(t, c, func() bool { return ended.Load() == timers && schedules.written.Load() > 0 })
		})
	})
}

// TestReactionsOutsideTheStepsCannotDeadlockThePool has a reaction that takes no share cancel a timer in a unit
// of work whose next command reads through the client. As many Client.Every functions as fire at once have a transaction
// of their own and cancel the same timer. With nothing set that is one, as in v0.223.0, and so it goes on
// from the smallest pool on which that did. The reaction is one of these:
//   - to an event of another service. A bus may bring any number of them at once. Here there are as many as
//     v0.223.0 has connections for: beside LISTEN, the two of a function and the one to read with.
//   - of a dead letter that Config.RedriveLadder redrives, beside a process that reacts too and has two connections.
func TestReactionsOutsideTheStepsCannotDeadlockThePool(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if !store.Postgres() {
			return // it locks no rows, and whoever waits for its one writer gives up after 5 s
		}
		for _, is := range []struct {
			name  string
			least int // the smallest pool on which v0.223.0 goes on
		}{{"deliveries", 5}, {"ladder", 8}} {
			for conns := is.least; conns <= 11; conns++ {
				t.Run(fmt.Sprintf("%s, MaxConns %d", is.name, conns), func(t *testing.T) {
					t.Parallel()
					own := store.Another(t)
					cfg := closeConfig(own)
					cfg.DB = timerPool(t, own, int32(conns))
					reactsOutsideTheSteps(t, cfg, is.name == "ladder", conns-is.least+1)
				})
			}
		}
	})
}

func reactsOutsideTheSteps(t *testing.T, cfg Config, ladder bool, deliveries int) {
	const functions = 8
	var c *Client
	var holding, others, ended atomic.Int64
	var timers int64
	locked := make(chan struct{})
	canceled := func() Command { return WithKey(CancelTimer(sharedRead()), "one") }
	until := func(ctx context.Context, what string, is func() bool) error {
		for !is() {
			if err := pollClose(ctx, what); err != nil {
				return err
			}
		}
		return nil
	}
	isLocked := func() bool {
		select {
		case <-locked:
			return true
		default:
			return false
		}
	}
	// waits has a transaction of its own, and waits for the row in another.
	waits := func(ctx context.Context, begun *atomic.Int64) error {
		tx, err := c.pool.Begin(ctx)
		if err != nil {
			return err
		}
		defer tx.Rollback(context.Background())
		begun.Add(1)
		if err := until(ctx, "the lock", isLocked); err != nil {
			return err
		}
		return c.Dispatch(ctx, canceled())
	}
	beside := int64(deliveries - 1) // how many others react
	if ladder {
		beside = 1
	}
	reg := cfg.Registry
	reg.Aggregates[0].Commands = append(reg.Aggregates[0].Commands, &CommandDef{
		Name: "ReadLease", New: func() Command { return &sharedCommand{} },
		Handle: func(ctx context.Context, _ AggregateState, cmd Command) ([]any, error) {
			close(locked)
			if err := until(ctx, "the other reactions", func() bool { return others.Load() >= beside }); err != nil {
				return nil, err
			}
			for range 50 { // a moment to come to the row
				if err := pollClose(ctx, "the others"); err != nil {
					return nil, err
				}
			}
			ns, id := cmd.CommandTarget()
			_, _, err := c.Load(ctx, "Lease", ns, id)
			return nil, err
		},
	})
	service := "Billing"
	process := &ReactorDef{Name: "outside", Events: []string{"Paid"}, From: FromOrigin}
	if ladder {
		service = ""
		process.Events = append(process.Events, "LeaseNoted")
		cfg.RedriveLadder = []time.Duration{time.Nanosecond}
	}
	reg.Events = append(reg.Events, &EventDef{Name: "Paid", Service: service, SchemaVersion: 1, New: func() any { return &intentEvent{} }})
	process.React = func(ctx context.Context, evt *Event) ([]Command, error) {
		if evt.Type == "LeaseNoted" {
			return nil, waits(ctx, &others)
		}
		if evt.GlobalSeq == 1000 { // the one that has the row
			err := until(ctx, "the functions", func() bool { return holding.Load() >= timers && (!ladder || others.Load() == 1) })
			return []Command{canceled(), sharedRead()}, err
		}
		if err := until(ctx, "the lock", isLocked); err != nil {
			return nil, err
		}
		others.Add(1)
		return []Command{canceled()}, nil
	}
	reg.Processes = append(reg.Processes, process)
	c = openCloseTest(t, cfg)
	plan, err := c.planPool(t.Context(), ladder)
	if err != nil {
		t.Fatal(err)
	}
	timers = int64(plan.timers)
	for i := range functions {
		if err := c.Every(fmt.Sprint("waits ", i), time.Hour, func(ctx context.Context) error {
			err := waits(ctx, &holding)
			if err == nil {
				ended.Add(1)
			}
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Schedule(t.Context(), WithKey(After(sharedRead(), time.Hour), "one")); err != nil {
		t.Fatal(err)
	}
	var published atomic.Int64
	want := int64(deliveries)
	if ladder {
		want = 0
		if err := c.Dispatch(t.Context(), noteLease()); err != nil {
			t.Fatal(err)
		}
		letter := &Event{Service: "Lease", Namespace: "ns", AggregateType: "Lease", AggregateID: uuid.New(), Version: 1, GlobalSeq: 1000,
			Type: "Paid", SchemaVersion: 1, At: nowUTC(), Data: &intentEvent{}}
		if err := c.park(t.Context(), "process:outside", letter, errors.New("it failed")); err != nil {
			t.Fatal(err)
		}
	}
	var begin sync.Once
	var delivering sync.WaitGroup
	defer delivering.Wait()
	delivers, cancel := context.WithTimeout(context.Background(), 25*time.Second) // later than poolRun fails: Close waits for them
	defer cancel()
	poolRun(t, c, func() bool {
		begin.Do(func() {
			for i := range want {
				delivering.Go(func() {
					env := &Envelope{Service: "Billing", Namespace: "ns", AggregateType: "Bill", AggregateID: uuid.NewString(),
						Version: 1, GlobalSeq: 1000 + i, Type: "Paid", SchemaVersion: 1, At: nowUTC().Format(time.RFC3339Nano), Data: []byte(`{}`)}
					err := cfg.Bus.Publish(delivers, env)
					for errors.Is(err, ErrSuperseded) && pollClose(delivers, "") == nil {
						err = cfg.Bus.Publish(delivers, env) // handed back before the first beat: a bus brings it again
					}
					if err == nil {
						published.Add(1)
					} else {
						t.Errorf("delivery %d: %v", i, err)
					}
				})
			}
		})
		return ended.Load() == functions && published.Load() == want
	})
	if n := countResource(t, openResourceTest(t, func() Config { cfg := cfg; cfg.DB = c.pool; return cfg }()), `SELECT count(*) FROM loom_dead_letters`); n != 0 {
		t.Errorf("%d dead letters", n)
	}
}
