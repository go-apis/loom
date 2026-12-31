package loom

import (
	"context"
	"database/sql"
	"errors"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/google/uuid"
)

// stopAt is a store that calls then once, as the first statement with that text goes out, or
// as the first transaction that ran one commits, or has. The statement and the commit go on.
type stopAt struct {
	Storage
	text   string
	commit bool
	after  bool        // the commit
	when   func() bool // nil, or whether to look out for it yet
	then   func()
	once   atomic.Bool
}

func (s *stopAt) seen(sql string) bool {
	return strings.Contains(sql, s.text) && (s.when == nil || s.when())
}

func (s *stopAt) stop() {
	if s.once.CompareAndSwap(false, true) {
		s.then()
	}
}

func (s *stopAt) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	if !s.commit && s.seen(sql) {
		s.stop()
	}
	return s.Storage.QueryRow(ctx, sql, args...)
}

func (s *stopAt) Begin(ctx context.Context) (Tx, error) {
	tx, err := s.Storage.Begin(ctx)
	if err != nil || !s.commit {
		return tx, err
	}
	return &stopAtTx{Tx: tx, s: s}, nil
}

type stopAtTx struct {
	Tx
	s    *stopAt
	seen bool
}

func (t *stopAtTx) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	t.seen = t.seen || t.s.seen(sql)
	return t.Tx.Exec(ctx, sql, args...)
}

func (t *stopAtTx) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	t.seen = t.seen || t.s.seen(sql)
	return t.Tx.QueryRow(ctx, sql, args...)
}

func (t *stopAtTx) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	t.seen = t.seen || t.s.seen(sql)
	return t.Tx.Query(ctx, sql, args...)
}

func (t *stopAtTx) Commit(ctx context.Context) error {
	if t.seen && !t.s.after {
		t.s.stop()
	}
	err := t.Tx.Commit(ctx)
	if t.seen && t.s.after {
		t.s.stop()
	}
	return err
}

// polledStore counts how often its client has looked for timers that are due, and for looks.
type polledStore struct {
	Storage
	timers, looks atomic.Int64
}

func (s *polledStore) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	rows, err := s.Storage.Query(ctx, sql, args...)
	if strings.Contains(sql, "FROM loom_timers WHERE service = $1 AND fire_at <= ") {
		s.timers.Add(1)
	} else if strings.Contains(sql, "next_look <= now()") {
		s.looks.Add(1)
	}
	return rows, err
}

// startPolled starts c. looked waits until c has looked for due work and has begun what it found: it
// reads the next page of timers only after that. Close then waits for the end of it.
func startPolled(t *testing.T, c *Client) (looked func()) {
	t.Helper()
	store := &polledStore{Storage: c.db}
	c.db = store
	startStopTest(t, c, context.Background())
	return func() {
		t.Helper()
		enough := store.timers.Load() + 10
		eventually(t, "the next client to look for due work", func() bool {
			return store.timers.Load() >= enough && (!c.loops() || store.looks.Load() > 0)
		})
	}
}

// startStopTest starts c, and closes it with the test if that ends early: its pool waits for it.
func startStopTest(t *testing.T, c *Client, ctx context.Context) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := c.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	if err := c.Start(ctx, 5*time.Millisecond); err != nil {
		t.Fatal(err)
	}
}

// deadlineNow is a context whose deadline comes when it is told to.
type deadlineNow struct {
	context.Context
	at   time.Time
	over atomic.Bool
	done chan struct{}
}

func (d *deadlineNow) Deadline() (time.Time, bool) { return d.at, true }
func (d *deadlineNow) Done() <-chan struct{}       { return d.done }
func (d *deadlineNow) Err() error {
	if d.over.Load() {
		return context.DeadlineExceeded
	}
	return nil
}

func (d *deadlineNow) come() {
	if d.over.CompareAndSwap(false, true) {
		close(d.done)
	}
}

// stopFold is a state that calls then once it has folded its events so far.
type stopFold struct {
	AggregateState
	then func()
}

func (s *stopFold) Fold(event string, payload any) error {
	defer s.then()
	return s.AggregateState.Fold(event, payload)
}

// stopWork is work that is due now, of each kind that a client starts by itself on
// its clock. Each says in what context it was called, and may end whenever it likes.
type stopWork struct {
	calls atomic.Int64
	dead  atomic.Int64 // calls that began after the stop
	do    func(ctx context.Context) error
}

func (w *stopWork) called(ctx context.Context) error {
	w.calls.Add(1)
	if ctx.Err() != nil {
		w.dead.Add(1)
	}
	if w.do != nil {
		return w.do(ctx)
	}
	return nil
}

// stopKinds has the ways in which a client starts such work: how it is declared, and how it is
// made due once.
var stopKinds = map[string]struct {
	declare func(t *testing.T, cfg *Config, w *stopWork)
	due     func(t *testing.T, c *Client)
	claim   string // what the statement says that claims it
}{
	"every": {
		due: func(t *testing.T, c *Client) {
			if err := c.ensureSchedules(t.Context()); err != nil {
				t.Fatal(err)
			}
		},
		claim: "UPDATE loom_timers",
	},
	"a schedule's command": {
		declare: func(_ *testing.T, cfg *Config, w *stopWork) {
			stopCommand(cfg, w)
			cfg.Registry.Schedules = []*ScheduleDef{{Name: "tick", Command: "NoteTimer", Every: time.Hour, New: func() Command { return stopNote() }}}
		},
		due: func(t *testing.T, c *Client) {
			if err := c.ensureSchedules(t.Context()); err != nil {
				t.Fatal(err)
			}
		},
		claim: "UPDATE loom_timers",
	},
	"a command": {
		declare: func(_ *testing.T, cfg *Config, w *stopWork) { stopCommand(cfg, w) },
		due: func(t *testing.T, c *Client) {
			timerSchedule(t, c, stopNote(), nowUTC().Add(-time.Hour), "note")
		},
		claim: "UPDATE loom_timers",
	},
	"a retry": {
		declare: func(_ *testing.T, cfg *Config, w *stopWork) {
			cfg.Registry.Processes = []*ReactorDef{{Name: "react", Events: []string{"LeaseNoted"}, Retry: &RetryPolicy{Max: 9, Min: time.Hour, MaxBackoff: time.Hour},
				React: func(ctx context.Context, _ *Event) ([]Command, error) { return nil, w.called(ctx) }}}
		},
		due: func(t *testing.T, c *Client) {
			evt := &Event{Service: "Lease", Namespace: "ns", AggregateType: "Lease", AggregateID: uuid.New(), GlobalSeq: 1 << 40,
				Version: 1, Type: "LeaseNoted", SchemaVersion: 1, Data: &intentEvent{}}
			if err := c.exhausted(t.Context(), "process:react", c.reg.Processes[0], evt, errors.New("scripted"), 3); err != nil {
				t.Fatal(err)
			}
			execResource(t, c, `UPDATE loom_timers SET fire_at=$1`, nowUTC().Add(-time.Hour))
		},
		claim: "UPDATE loom_timers",
	},
	"a look": {
		declare: func(_ *testing.T, cfg *Config, w *stopWork) {
			cfg.Registry.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) { return nil, w.called(ctx) }
		},
		due:   stopLookDue,
		claim: "SELECT clock_timestamp() FROM loom_loop_due",
	},
	"a look with a command": {
		declare: func(_ *testing.T, cfg *Config, w *stopWork) {
			stopCommand(cfg, w)
			cfg.Registry.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
				if LookingAt(ctx).ID != timerBacklogInstance(2) {
					return nil, nil // the command's own instance has looks too
				}
				return []Command{stopNote()}, nil
			}
		},
		due:   stopLookDue,
		claim: "SELECT clock_timestamp() FROM loom_loop_due",
	},
}

func stopNote() *timerNote {
	return &timerNote{CommandBase: CommandBase{Namespace: "ns", AggregateID: timerBacklogInstance(1)}, Name: "note"}
}

func stopCommand(cfg *Config, w *stopWork) {
	notes := cfg.Registry.Aggregates[0].Commands
	notes[len(notes)-1].Handle = func(ctx context.Context, _ AggregateState, _ Command) ([]any, error) {
		return []any{&intentEvent{}}, w.called(ctx)
	}
}

func stopLookDue(t *testing.T, c *Client) {
	execResource(t, c, `INSERT INTO loom_loop_due (service, aggregate_type, namespace, aggregate_id, next_look) VALUES ($1,'Lease','ns',$2,$3)`,
		c.reg.Service, timerBacklogInstance(2), nowUTC().Add(-time.Hour))
}

// A client that stops begins nothing more, however far it had got: a claim that was on its
// way comes back. What it had begun and what then ran to its end is recorded, and the next
// client does not do it again.
func TestStopStartsNoCallback(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for name, kind := range stopKinds {
			// The first client is stopped by what use makes of it, and the next one is not.
			type stopped struct {
				first, next stopWork
				events      int // that its commands have committed
			}
			commands := strings.Contains(name, "command")
			// again says how often the next client is to call it, which is waited for. With deadline
			// the first client has one, and is stopped by that.
			runUntil := func(t *testing.T, deadline bool, again int64, use func(c *Client, s *stopped, stop func())) *stopped {
				store := store.Own(t)
				s := &stopped{}
				open := func(w *stopWork) *Client {
					cfg := timerConfig(store)
					cfg.DB = timerPool(t, store, 8)
					if kind.declare != nil {
						kind.declare(t, &cfg, w)
					}
					c := openCloseTest(t, cfg)
					if name == "every" {
						if err := c.Every("tick", time.Hour, w.called); err != nil {
							t.Fatal(err)
						}
					}
					return c
				}
				c := open(&s.first)
				kind.due(t, c)
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				if deadline { // earlier than what a look has by itself
					until := &deadlineNow{Context: context.Background(), at: time.Now().Add(10 * time.Second), done: make(chan struct{})}
					ctx, cancel = until, until.come
				}
				use(c, s, cancel)
				startStopTest(t, c, ctx)
				select {
				case <-ctx.Done():
				case <-time.After(30 * time.Second):
					t.Error("it was not stopped")
				}
				if err := c.Close(context.Background()); err != nil {
					t.Fatal(err)
				}
				if c.pool != nil {
					c.pool.Close()
				}
				c = open(&s.next)
				looked := startPolled(t, c)
				events := func() int { return countResource(t, c, `SELECT count(*) FROM loom_events`) }
				eventually(t, "the next client to do what is left", func() bool {
					return s.next.calls.Load() >= again && (!commands || events() > 0)
				})
				looked() // and what else is due has begun
				if err := c.Close(context.Background()); err != nil {
					t.Fatal(err)
				}
				s.events = countResource(t, openResourceTest(t, Config{DB: store.DB, SQLitePath: store.SQLitePath, Registry: c.reg}), `SELECT count(*) FROM loom_events`)
				return s
			}
			run := func(t *testing.T, again int64, use func(c *Client, s *stopped, stop func())) *stopped {
				t.Helper()
				return runUntil(t, false, again, use)
			}
			want := func(t *testing.T, s *stopped, first, next int64) {
				t.Helper()
				if n, m := s.first.calls.Load(), s.next.calls.Load(); n != first || m != next || s.first.dead.Load() > 0 {
					t.Errorf("called %d times and then %d, want %d and %d; %d of them after the stop", n, m, first, next, s.first.dead.Load())
				}
				if commands && s.events != 1 {
					t.Errorf("its command has taken effect %d times", s.events)
				}
			}

			t.Run(name, func(t *testing.T) {
				t.Parallel()
				t.Run("claimed as the stop comes", func(t *testing.T) {
					t.Parallel()
					want(t, run(t, 1, func(c *Client, _ *stopped, stop func()) {
						c.db = &stopAt{Storage: c.db, text: kind.claim, then: stop}
					}), 0, 1)
				})
				t.Run("running as the stop comes", func(t *testing.T) {
					t.Parallel()
					s := run(t, map[bool]int64{true: 1}[commands], func(_ *Client, s *stopped, stop func()) {
						s.first.do = func(context.Context) error { stop(); return nil }
					})
					if commands { // the handler has ended, but its transaction cannot
						want(t, s, 1, 1)
					} else {
						want(t, s, 1, 0)
					}
				})
				if !commands {
					t.Run("running as the deadline comes", func(t *testing.T) {
						t.Parallel()
						want(t, runUntil(t, true, 0, func(_ *Client, s *stopped, stop func()) {
							s.first.do = func(ctx context.Context) error { stop(); <-ctx.Done(); return nil }
						}), 1, 0)
					})
				}
				t.Run("cut off by the stop", func(t *testing.T) {
					t.Parallel()
					want(t, run(t, 1, func(_ *Client, s *stopped, stop func()) {
						s.first.do = func(ctx context.Context) error { stop(); <-ctx.Done(); return ctx.Err() }
					}), 1, 1)
				})
				if !commands {
					return
				}
				t.Run("its state is read as the stop comes", func(t *testing.T) {
					t.Parallel()
					s := run(t, 1, func(c *Client, s *stopped, stop func()) {
						if err := c.Dispatch(t.Context(), stopNote()); err != nil { // there is something to fold
							t.Fatal(err)
						}
						s.first.calls.Store(0)
						state := c.reg.Aggregates[0].NewState
						c.reg.Aggregates[0].NewState = func() AggregateState { return &stopFold{state(), stop} }
					})
					s.events-- // that one
					want(t, s, 0, 1)
				})
				t.Run("a policy runs as the stop comes", func(t *testing.T) {
					t.Parallel()
					var late atomic.Int64
					want(t, run(t, 1, func(c *Client, _ *stopped, stop func()) {
						for range 2 {
							c.reg.Policies = append(c.reg.Policies, &ReactorDef{Name: "stops", Events: []string{"LeaseNoted"},
								React: func(ctx context.Context, _ *Event) ([]Command, error) {
									if ctx.Err() != nil {
										late.Add(1)
									}
									stop()
									return nil, nil
								}})
						}
					}), 1, 1)
					if late.Load() > 0 {
						t.Error("a policy was called after the stop")
					}
				})
				t.Run("committing as the stop comes", func(t *testing.T) {
					t.Parallel()
					s := run(t, map[bool]int64{false: 1}[store.Postgres()], func(c *Client, _ *stopped, stop func()) {
						c.db = &stopAt{Storage: c.db, text: "INSERT INTO loom_events", commit: true, then: stop}
					})
					if store.Postgres() {
						want(t, s, 1, 0)
					} else { // the driver rolls a transaction back when its context ends
						want(t, s, 1, 1)
					}
				})
				t.Run("committed as the stop comes", func(t *testing.T) {
					t.Parallel()
					want(t, run(t, 0, func(c *Client, _ *stopped, stop func()) {
						c.db = &stopAt{Storage: c.db, text: "INSERT INTO loom_events", commit: true, after: true, then: stop}
					}), 1, 0)
				})
			})
		}
	})
}

// stalledAt is a store that answers nothing for a while from begin on, as one whose rows
// somebody else has locked. Whatever then waits ends early only with its context.
type stalledAt struct {
	Storage
	length time.Duration
	once   sync.Once
	until  atomic.Pointer[time.Time]
}

func (s *stalledAt) begin() {
	s.once.Do(func() { until := time.Now().Add(s.length); s.until.Store(&until) })
}

func (s *stalledAt) wait(ctx context.Context) error {
	until := s.until.Load()
	if until == nil {
		return nil
	}
	select {
	case <-time.After(time.Until(*until)):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *stalledAt) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	if err := s.wait(ctx); err != nil {
		return nil, err
	}
	return s.Storage.Exec(ctx, sql, args...)
}

func (s *stalledAt) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	if err := s.wait(ctx); err != nil {
		return failedLoopRow{err}
	}
	return s.Storage.QueryRow(ctx, sql, args...)
}

func (s *stalledAt) Begin(ctx context.Context) (Tx, error) {
	if err := s.wait(ctx); err != nil {
		return nil, err
	}
	return s.Storage.Begin(ctx)
}

// follower is a client that runs beside the one that stops, and is to take the lead of the processes from it.
type follower struct {
	leader, follower int64 // the generations, or -1
	asks             bool  // the stop comes once the leader has begun to yield to it
}

// besidePoll is how often it tries for the lead. It is short beside the stall of the store, and long enough for a leader
// that is asked to yield to answer (takeOver).
const besidePoll = 100 * time.Millisecond

// However long the store takes to record what had ended when the client stopped, it is recorded:
// the next client does not do it again.
func TestAStopWaitsForTheRecord(t *testing.T) {
	const grace = 250 * time.Millisecond // and not the 5 s of a service (timerStopGrace)
	const stall = 2 * grace
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		type work struct {
			declare        func(cfg *Config, w *stopWork)
			every, command bool
			due            func(t *testing.T, c *Client)
			hold           func(c *Client) (release func()) // instead of a store that stalls
			another        bool                             // is due behind it, which has yet to run
			looked         func(t *testing.T, c *Client)    // waits until the next client would have done it again, if not as startPolled does
			beside         *follower                        // nil if the next client starts only once the first has closed
		}
		check := func(t *testing.T, kind work) {
			t.Parallel()
			store := store.Own(t)
			pool := timerPool(t, store, 8)
			var first, next stopWork
			open := func(w *stopWork, generation int64) *Client {
				cfg := timerConfig(store)
				cfg.DB, cfg.Generation = pool, generation
				if kind.declare != nil {
					kind.declare(&cfg, w)
				}
				c := openCloseTest(t, cfg)
				c.stopGrace = grace
				if kind.every {
					if err := c.Every("tick", time.Hour, w.called); err != nil {
						t.Fatal(err)
					}
				}
				return c
			}
			beside := kind.beside
			if beside == nil {
				beside = &follower{leader: -1, follower: -1}
			}
			c := open(&first, beside.leader)
			kind.due(t, c)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var release func()
			var after *Client
			slow := &stalledAt{Storage: c.db, length: stall}
			stop := func() {
				if kind.hold != nil {
					release = kind.hold(c)
				} else {
					slow.begin()
				}
				if kind.beside != nil {
					if err := after.Start(context.Background(), besidePoll); err != nil {
						t.Error(err)
					}
					if beside.asks { // and the first client has heard it
						for until := time.Now().Add(20 * time.Second); c.Leading() && time.Now().Before(until); {
							runtime.Gosched()
						}
					}
				}
				cancel()
			}
			if kind.beside != nil {
				after = open(&next, beside.follower)
				t.Cleanup(func() {
					if err := after.Close(context.Background()); err != nil {
						t.Error(err)
					}
				})
			}
			c.db = slow
			switch {
			case kind.another: // stop as that one is claimed, which on PostgreSQL also records the first
				var ran atomic.Bool
				first.do = func(context.Context) error { ran.Store(true); return nil }
				c.db = &stopAt{Storage: c.db, text: "UPDATE loom_timers", when: ran.Load, then: stop}
			case kind.command:
				c.db = &stopAt{Storage: c.db, text: "INSERT INTO loom_events", commit: true, after: true, then: stop}
			default:
				first.do = func(context.Context) error { stop(); return nil }
			}
			startStopTest(t, c, ctx)
			select {
			case <-ctx.Done():
			case <-time.After(30 * time.Second):
				t.Fatal("it was not stopped")
			}
			if release != nil {
				time.AfterFunc(stall, release)
			}
			if err := c.Close(context.Background()); err != nil {
				t.Fatal(err)
			}
			looked := func() {}
			if c = after; c == nil {
				c = open(&next, -1)
				looked = startPolled(t, c)
			}
			left := int64(0)
			if kind.another {
				left = 1
			}
			eventually(t, "the next client to do what is left", func() bool { return next.calls.Load() >= left })
			if looked(); kind.looked != nil {
				kind.looked(t, c)
			}
			if n, m := first.calls.Load(), next.calls.Load(); n != 1 || m != left {
				t.Errorf("called %d times and then %d, want 1 and %d", n, m, left)
			}
			if n := countResource(t, c, `SELECT count(*) FROM loom_events WHERE aggregate_id=$1`, timerBacklogInstance(1)); kind.command && n != 1+int(left) {
				t.Errorf("its command has taken effect %d times", n)
			}
			// A claimed one would run again too, only minutes later.
			if n := countResource(t, c, `SELECT count(*) FROM loom_batch_items WHERE status='working'`); n != 0 {
				t.Error("the batch item is not recorded")
			}
			if err := c.Close(context.Background()); err != nil {
				t.Fatal(err)
			}
		}
		for name, kind := range stopKinds {
			t.Run(name, func(t *testing.T) {
				check(t, work{
					declare: func(cfg *Config, w *stopWork) {
						if kind.declare != nil {
							kind.declare(t, cfg, w)
						}
					},
					every: name == "every", command: strings.Contains(name, "command"), due: kind.due,
				})
			})
		}
		t.Run("a batch item", func(t *testing.T) {
			check(t, work{declare: stopCommand, command: true, due: func(t *testing.T, c *Client) {
				if _, err := c.EnqueueBatch(t.Context(), "ns", []Command{stopNote()}); err != nil {
					t.Fatal(err)
				}
			}})
		})
		// A process reacts to an event of its own service, and its checkpoint says so.
		reaction := func(name string, commands int, beside *follower) {
			t.Run(name, func(t *testing.T) {
				later := make(chan struct{}) // it has come to an event behind that one
				event := func(t *testing.T, c *Client, n int) {
					t.Helper()
					if err := c.Dispatch(t.Context(), &intentCommand{CommandBase: CommandBase{Namespace: "ns", AggregateID: timerBacklogInstance(n)}}); err != nil {
						t.Fatal(err)
					}
				}
				check(t, work{
					command: commands > 0, beside: beside,
					declare: func(cfg *Config, w *stopWork) {
						cfg.Registry.Processes = []*ReactorDef{{Name: "react", Events: []string{"LeaseNoted"}, From: FromOrigin,
							React: func(ctx context.Context, evt *Event) ([]Command, error) {
								switch evt.AggregateID {
								case timerBacklogInstance(2):
									return []Command{stopNote()}[:commands], w.called(ctx)
								case timerBacklogInstance(3):
									close(later)
								}
								return nil, nil
							}}}
					},
					due: func(t *testing.T, c *Client) { // by another client: this one's store is changed yet
						other := openResourceTest(t, Config{DB: c.pool, SQLitePath: c.sqlitePath, Registry: c.reg, Generation: -1, Logger: c.log})
						event(t, other, 2)
						if err := other.Close(context.Background()); err != nil {
							t.Fatal(err)
						}
					},
					looked: func(t *testing.T, c *Client) {
						event(t, c, 3)
						select {
						case <-later:
						case <-time.After(20 * time.Second):
							t.Error("the next client's process has not come to the later event")
						}
					},
				})
			})
		}
		for name, commands := range map[string]int{"a reaction": 0, "a reaction's command": 1} {
			reaction(name, commands, nil)
			if !store.Postgres() {
				continue // it is one client's
			}
			// Another one is there to take the lead as soon as it can.
			for how, beside := range map[string]follower{
				"beside a follower":                       {leader: -1, follower: -1},
				"beside a follower of its generation":     {leader: 1, follower: 1},
				"beside a follower of a newer generation": {leader: 1, follower: 2},
				"as it yields to a newer generation":      {leader: 1, follower: 2, asks: true},
			} {
				reaction(name+" "+how, commands, &beside)
			}
		}
		t.Run("a command before another", func(t *testing.T) {
			check(t, work{declare: stopCommand, command: true, another: true, due: func(t *testing.T, c *Client) {
				timerSchedule(t, c, stopNote(), nowUTC().Add(-time.Hour), "note")
				timerSchedule(t, c, stopNote(), nowUTC().Add(-time.Minute), "note 2")
			}})
		})
		if !store.Postgres() {
			return
		}
		t.Run("a transaction holds the row of an every", func(t *testing.T) {
			check(t, work{every: true, due: stopKinds["every"].due, hold: func(c *Client) func() {
				tx, err := c.db.Begin(context.Background())
				if err != nil {
					t.Error(err)
					return nil
				}
				if _, err := tx.Exec(context.Background(), `SELECT 1 FROM loom_timers FOR UPDATE`); err != nil {
					t.Error(err)
				}
				return func() { _ = tx.Rollback(context.Background()) }
			}})
		})
	})
}

// A reaction that does not return after the stop keeps the lead of the processes from another client only for so long.
func TestAHungReactionGivesTheLeadUp(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if !store.Postgres() {
			return // no other client can take it
		}
		hangs := newCloseGate(t)
		open := func(react func()) *Client {
			cfg := timerConfig(store)
			cfg.Registry.Processes = []*ReactorDef{{Name: "react", Events: []string{"LeaseNoted"}, From: FromOrigin,
				React: func(context.Context, *Event) ([]Command, error) { react(); return nil, nil }}}
			return openCloseTest(t, cfg)
		}
		first, next := open(hangs.wait), open(func() {})
		first.leaseDrain = 250 * time.Millisecond
		if err := first.Dispatch(t.Context(), stopNote()); err != nil {
			t.Fatal(err)
		}
		ctx, stop := context.WithCancel(context.Background())
		defer stop()
		startStopTest(t, first, ctx)
		hangs.reached(t, "the reaction")
		startStopTest(t, next, context.Background())
		began := time.Now()
		stop()
		eventually(t, "the next client to lead", next.Leading)
		if waited := time.Since(began); waited < first.leaseDrain {
			t.Errorf("it leads after %s", waited)
		}
		if first.procSteps.Load() == 0 {
			t.Error("the reaction has returned")
		}
		hangs.release()
	})
}

// The stop may come after the last look at it, while it is found out what to call. So whoever calls looks once more.
func TestAStoppedClientCallsNothing(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		var calls stopWork
		c := openCloseTest(t, timerConfig(store))
		if err := c.Every("tick", time.Hour, calls.called); err != nil {
			t.Fatal(err)
		}
		ctx, stop := context.WithCancel(t.Context())
		stop()
		if err := c.fireSchedule(ctx, dueTimer{key: scheduleKeyPrefix + "tick"}); !errors.Is(err, context.Canceled) {
			t.Errorf("the schedule answers %v", err)
		}
		p := &ReactorDef{Name: "react", React: func(ctx context.Context, _ *Event) ([]Command, error) { return nil, calls.called(ctx) }}
		if err := c.react(ctx, p, &Event{Service: "Lease"}); !errors.Is(err, context.Canceled) {
			t.Errorf("the reaction answers %v", err)
		}
		if n := calls.calls.Load(); n > 0 {
			t.Errorf("%d were called after the stop", n)
		}
	})
}

// stopOnceAsked is a context that ends just after it was asked whether it has, once it is armed.
type stopOnceAsked struct {
	context.Context
	armed atomic.Bool
	stop  context.CancelFunc
}

func (s *stopOnceAsked) Err() error {
	err := s.Context.Err()
	if s.armed.CompareAndSwap(true, false) {
		s.stop()
	}
	return err
}

// The stop may come while it is found out whether it has. A look without a command that has returned has ended all the
// same: it is recorded, and is not made again.
func TestAStopWhileALookIsJudgedKeepsIt(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		inner, stop := context.WithCancel(t.Context())
		ctx := &stopOnceAsked{Context: inner, stop: stop}
		looks := 0
		cfg := timerConfig(store)
		cfg.Registry.Aggregates[0].Look = func(context.Context) ([]Command, error) {
			looks++
			ctx.armed.Store(true)
			return nil, nil
		}
		c := openCloseTest(t, cfg)
		stopLookDue(t, c)
		if n, err := c.lookDue(ctx, 1); n != 1 || err != nil {
			t.Errorf("%d looks, %v", n, err)
		}
		stop() // if nothing has asked the client's context since the look
		if n, err := c.lookDue(t.Context(), 1); n != 0 || err != nil || looks != 1 {
			t.Errorf("the next client made %d looks, %v: it was called %d times", n, err, looks)
		}
	})
}

// Only the end of the client lets a commit go on. A caller who gives a command up before that has given it up,
// also one that the client itself has called.
func TestACanceledDispatchDoesNotCommit(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, by := range []string{"a caller", "an every"} {
			t.Run(by, func(t *testing.T) {
				t.Parallel()
				cfg := timerConfig(store.Own(t))
				var cancel atomic.Pointer[context.CancelFunc]
				cfg.Registry.Policies = append(cfg.Registry.Policies, &ReactorDef{Name: "last", Events: []string{"LeaseNoted"},
					React: func(context.Context, *Event) ([]Command, error) { (*cancel.Load())(); return nil, nil }})
				c := openCloseTest(t, cfg)
				dispatch := func(ctx context.Context) error {
					ctx, stop := context.WithCancel(ctx)
					defer stop()
					cancel.Store(&stop)
					return c.Dispatch(ctx, stopNote())
				}
				var err error
				if by == "a caller" {
					err = dispatch(t.Context())
				} else {
					ended := make(chan error, 1)
					if err := c.Every("tick", time.Hour, func(ctx context.Context) error { ended <- dispatch(ctx); return nil }); err != nil {
						t.Fatal(err)
					}
					startStopTest(t, c, context.Background())
					select {
					case err = <-ended:
					case <-time.After(30 * time.Second):
						t.Fatal("it was not called")
					}
				}
				// database/sql may have rolled back by itself before the commit, as the context ended.
				if !errors.Is(err, context.Canceled) && (store.Postgres() || !errors.Is(err, sql.ErrTxDone)) {
					t.Errorf("it answers %v", err)
				}
				if n := countResource(t, c, `SELECT count(*) FROM loom_events`); n != 0 {
					t.Errorf("%d events have been stored", n)
				}
			})
		}
	})
}
