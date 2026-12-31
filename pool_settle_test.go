package loom

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/google/uuid"
)

// settleAsk is a command whose event has the name that it is given.
type (
	settleAsk struct {
		CommandBase
		Event string
	}
	settleAsked struct{ Event string }
)

func (*settleAsk) LoomCommand() string   { return "Ask" }
func (e *settleAsked) LoomEvent() string { return e.Event }

// settledTimers sees when the row of a command that has run is about to be deleted.
type settledTimers struct {
	Storage
	begins func()
}

func (s *settledTimers) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	if sql == timerDelete {
		s.begins()
	}
	return s.Storage.Exec(ctx, sql, args...)
}

// TestSettlingATimerCannotDeadlockThePool has a reaction cancel all timers that fire,
// in a unit of work whose next command reads through the client. Until that has read, nobody
// gets on who needs those rows: the timers, to delete them, and other reactions that cancel
// one too. If any of these waits on a connection that the pool has not counted, none is
// left for the read, and all wait for ever. It runs on each pool up to ten that has room for them, with one timer, as with nothing
// set, and with as many as fit. By default 5 and 6 let as many processes react as v0.223.0 did, which is one too many
// for this, and 4 has room for no reaction at all beside a connection to work with. There it can happen
// as it could in v0.223.0 (docs/cloud-run.md).
func TestSettlingATimerCannotDeadlockThePool(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if !store.Postgres() {
			return // it locks no rows, and whoever waits for its one writer gives up after 5 s
		}
		for _, processes := range []int{1, 8} {
			for conns := 5; conns <= 10; conns++ {
				for _, timers := range []int{0, 8} {
					if timers > 0 && (processes > 1 || conns < 9) {
						continue // one fires all the same
					}
					t.Run(fmt.Sprintf("MaxConns %d, %d processes, TimerConcurrency %d", conns, processes, timers), func(t *testing.T) {
						t.Parallel()
						own := store.Another(t)
						cfg := closeConfig(own)
						cfg.DB, cfg.TimerConcurrency = timerPool(t, own, int32(conns)), timers
						if processes > 1 && conns < 7 {
							cfg.StepConcurrency = conns - 4 // LISTEN, the lease, the timer, and one to work with
						}
						settleBesideACancel(t, own, cfg, processes)
					})
				}
			}
		}
	})
}

func settleBesideACancel(t *testing.T, store e2e.ResourceStore, cfg Config, processes int) {
	pool := cfg.DB
	var c *Client
	var firing, deletes, canceled, reads atomic.Int64
	open := make(chan struct{})   // the commands of the timers may go on
	locked := make(chan struct{}) // the reaction has their rows
	lock := sync.OnceFunc(func() { close(locked) })
	var timers int64
	target := uuid.New()
	timer := func(i int64) Command {
		return &sharedCommand{CommandBase{Namespace: fmt.Sprint("timer ", i), AggregateID: target}}
	}

	reg := cfg.Registry
	for _, name := range []string{"First", "Others", "Unused"} {
		reg.Events = append(reg.Events, &EventDef{Name: name, SchemaVersion: 1, New: func() any { return &settleAsked{Event: name} }})
	}
	reg.Aggregates[0].Commands = append(reg.Aggregates[0].Commands, &CommandDef{
		Name: "Ask", New: func() Command { return &settleAsk{} }, Emits: []string{"First", "Others"},
		Handle: func(_ context.Context, _ AggregateState, cmd Command) ([]any, error) {
			return []any{&settleAsked{cmd.(*settleAsk).Event}}, nil
		},
	}, &CommandDef{
		Name: "ReadLease", New: func() Command { return &sharedCommand{} }, Emits: []string{"LeaseNoted"},
		Handle: func(ctx context.Context, _ AggregateState, cmd Command) ([]any, error) {
			ns, id := cmd.CommandTarget()
			if strings.HasPrefix(ns, "timer ") {
				firing.Add(1)
				select {
				case <-open:
					return []any{&intentEvent{}}, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			lock()
			// Once the timers are being deleted, whoever waited for their shares may need a moment
			// to come to the rows. So it reads again and again.
			for range 50 {
				for deletes.Load() < timers {
					if err := pollClose(ctx, "the timers"); err != nil {
						return nil, err
					}
				}
				if _, _, err := c.Load(ctx, "Lease", ns, id); err != nil {
					return nil, err
				}
				reads.Add(1)
				if err := pollClose(ctx, "the others"); err != nil {
					return nil, err
				}
			}
			return []any{&intentEvent{}}, nil
		},
	})
	for i := range processes {
		reg.Processes = append(reg.Processes, &ReactorDef{Name: fmt.Sprint("process", i), Events: []string{"Unused"}, From: FromOrigin,
			React: func(context.Context, *Event) ([]Command, error) {
				canceled.Add(1)
				if i > 0 {
					return []Command{CancelTimer(timer(0))}, nil
				}
				var cmds []Command
				for i := range timers {
					cmds = append(cmds, CancelTimer(timer(i)))
				}
				return append(cmds, sharedRead()), nil
			}})
	}
	plan, err := openCloseTest(t, cfg).planPool(t.Context(), true)
	if err != nil {
		t.Fatal(err)
	}
	timers = int64(plan.timers)
	reg.Processes[0].Events = []string{"First"}
	for i := 1; i < plan.steps; i++ {
		reg.Processes[i].Events = []string{"Others"}
	}
	c = openResourceTest(t, cfg)
	c.db = &settledTimers{c.db, func() { deletes.Add(1) }}
	for i := range timers {
		if err := c.Schedule(t.Context(), At(timer(i), nowUTC().Add(-time.Hour))); err != nil {
			t.Fatal(err)
		}
	}
	seed := closeConfig(store)
	seed.Registry = reg
	other := openResourceTest(t, seed) // with connections of its own
	ask := func(event string) {
		t.Helper()
		if err := other.Dispatch(t.Context(), &settleAsk{CommandBase{Namespace: "ns", AggregateID: uuid.New()}, event}); err != nil {
			t.Fatal(err)
		}
	}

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
	eventually(t, "all timers to fire", func() bool { return firing.Load() == timers })
	ask("First")
	eventually(t, "the reaction to cancel them", func() bool {
		select {
		case <-locked:
			return true
		default:
			return false
		}
	})
	ask("Others")
	eventually(t, "every share to be taken, and every other reaction to wait", func() bool {
		return len(c.shares.timers) == plan.timers && len(c.shares.steps) == plan.steps
	})
	close(open)
	deadline := time.Now().Add(20 * time.Second)
	for canceled.Load() < int64(plan.steps) || reads.Load() < 50 || len(c.shares.timers)+len(c.shares.steps) > 0 {
		if time.Now().After(deadline) {
			t.Fatalf("%+v: %d of %d timers are being deleted, %d of %d reactions began, one has read %d of 50 times, and %d of %d connections are taken",
				plan, deletes.Load(), timers, canceled.Load(), plan.steps, reads.Load(), pool.Stat().AcquiredConns(), pool.Config().MaxConns)
		}
		_ = pollClose(ctx, "")
	}
	if n := countResource(t, other, `SELECT count(*) FROM loom_timers`); n != 0 {
		t.Errorf("%d timers are left", n)
	}
	if n := countResource(t, other, `SELECT count(*) FROM loom_dead_letters`); n != 0 {
		t.Errorf("%d dead letters", n)
	}
}

// sharedStatements fails the test for a statement of a process step that writes, or locks a row,
// and so may wait for a command under way, while the step has no share.
type sharedStatements struct {
	Storage
	t      *testing.T
	shares *poolShares
	seen   int
}

func (s *sharedStatements) check(ctx context.Context, sql string) {
	if ctx.Value(hookedKey{}) == nil || !settleWrites.MatchString(sql) {
		return
	}
	if s.seen++; len(s.shares.steps) != 1 {
		s.t.Errorf("a step has no share for %s", strings.Join(strings.Fields(sql), " "))
	}
}

var settleWrites = regexp.MustCompile(`^\s*(INSERT|UPDATE|DELETE|BEGIN|WITH)|FOR (NO KEY )?(UPDATE|SHARE)`)

func (s *sharedStatements) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	s.check(ctx, sql)
	return s.Storage.Query(ctx, sql, args...)
}

func (s *sharedStatements) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	if sql != probeCheckpointSQL { // it reads
		s.check(ctx, sql)
	}
	return s.Storage.QueryRow(ctx, sql, args...)
}

func (s *sharedStatements) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	s.check(ctx, sql)
	return s.Storage.Exec(ctx, sql, args...)
}

func (s *sharedStatements) Begin(ctx context.Context) (Tx, error) {
	s.check(ctx, "BEGIN")
	return s.Storage.Begin(ctx)
}

// TestAProcessSettlesWithItsShare looks at each statement of a process that takes the lead, reacts,
// parks, arms a retry, and passes what was dismissed. All that a step writes counts against
// the pool: its row in the store may be locked by a command that waits for a connection.
func TestAProcessSettlesWithItsShare(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, version := range []int{0, 1} {
			for _, retry := range []*RetryPolicy{nil, {Max: 3, Min: time.Minute, MaxBackoff: time.Minute}} {
				t.Run(fmt.Sprintf("version %d, retries %t", version, retry != nil), func(t *testing.T) {
					t.Parallel()
					r := newDeliveryRig(t, store)
					r.retry = retry
					r.deploy(r.process(r.reaction(version, "Paid")))
					r.Client.shares = poolPlan{timers: 1, steps: 1}.open()
					seen := &sharedStatements{Storage: r.db, t: t, shares: r.Client.shares}
					r.db = seen
					ctx := context.WithValue(t.Context(), hookedKey{}, true)
					steps := func(want ...string) {
						t.Helper()
						seen.seen = 0
						for range 3 {
							if _, err := r.take(ctx); err != nil {
								t.Fatal(err)
							}
						}
						r.ran(want...)
						if seen.seen == 0 && len(want) > 0 {
							t.Fatal("no statement was seen")
						}
						if n := len(r.Client.shares.timers) + len(r.Client.shares.steps); n != 0 {
							t.Fatalf("%d shares are still taken", n)
						}
					}
					ran := fmt.Sprintf("Paid@%d", version)
					r.pay()
					r.pay()
					steps(ran, ran)
					r.say = func(context.Context, int, *Event) error { return Persistent(errors.New("no")) }
					if retry != nil {
						r.say = func(context.Context, int, *Event) error { return NotYet("later") }
					}
					r.pay()
					steps(ran)
					if letters, err := r.DeadLetters(t.Context(), 0); err != nil {
						t.Fatal(err)
					} else if len(letters) > 0 {
						if _, err := r.DismissDeadLetter(WithMeta(t.Context(), Metadata{Actor: "operator"}), letters[0].ID, "over"); err != nil {
							t.Fatal(err)
						}
					}
					r.say = nil
					r.closes()
					r.leader.term.Add(1)
					steps()
					r.pay()
					steps(ran)
				})
			}
		}
	})
}
