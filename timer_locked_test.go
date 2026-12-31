package loom

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/faultschedule"
)

const lockedPoll = 10 * time.Second

// lockedRig is a runner on the simulated clock with timers to one instance, "a" to "d" in due order, and transactions of others that hold
// rows of them.
type lockedRig struct {
	timersByHand
	c     *Client
	clock *faultschedule.Clock
	log   *noteLog
	out   *strings.Builder
}

func newLockedRig(t *testing.T, store e2e.ResourceStore, slots int, wide bool, gated ...string) *lockedRig {
	r := &lockedRig{clock: faultschedule.NewClock(timerTestStart), log: &noteLog{}, out: &strings.Builder{}}
	cfg := timerConfig(store)
	cfg.TimerConcurrency = slots
	cfg.Logger = slog.New(slog.NewTextHandler(r.out, &slog.HandlerOptions{Level: slog.LevelWarn}))
	r.c = openTimerTest(t, cfg, r.clock)
	if wide {
		r.c.widen(r.c.commandOwner("NoteTimer"))
	}
	note := r.log.note(t, gated...)
	for i, name := range []string{"a", "b", "c", "d"} {
		timerSchedule(t, r.c, note(name), timerTestStart.Add(time.Duration(i-10)*time.Second), name)
	}
	r.timersByHand = timersOf(t, r.c, slots)
	return r
}

// polls is one poll, and waits until nothing fires.
func (r *lockedRig) polls() {
	r.t.Helper()
	for r.step(); len(r.firing) > 0; {
		r.ends()
	}
}

// passes lets so many polls go by.
func (r *lockedRig) passes(polls int) {
	r.t.Helper()
	for range polls {
		timerAdvance(r.t, r.clock, lockedPoll)
		r.polls()
	}
}

func (r *lockedRig) holds(sql string) (tx Tx) {
	r.t.Helper()
	tx, err := r.c.db.Begin(context.Background())
	if err != nil {
		r.t.Fatal(err)
	}
	r.t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	if tag, err := tx.Exec(r.t.Context(), sql); err != nil || tag.RowsAffected() == 0 {
		r.t.Fatal(tag, err)
	}
	return tx
}

func (r *lockedRig) warned(keys ...string) {
	r.t.Helper()
	var got []string
	for _, line := range strings.Split(r.out.String(), "\n") {
		if strings.Contains(line, "a timer is passed over") {
			_, key, _ := strings.Cut(line, " key=")
			got = append(got, strings.Fields(key)[0])
		}
	}
	if !slices.Equal(got, keys) {
		r.t.Fatalf("warned of %q, want %q:\n%s", got, keys, r.out)
	}
}

// Behind a timer whose row another transaction holds locked nothing of its instance fires for 30 seconds, and everything after
// that, in order. The locked one fires once it can.
func TestALockedTimerHoldsUpTheNextForSoLong(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if !store.Postgres() {
			return // it has one writer, and no locked rows
		}
		type step struct {
			polls  int      // so many later
			ran    []string // these have
			passed []string // and there is a warning for each of these
		}
		for _, is := range []struct {
			name, sql string
			slots     int
			wide      bool
			steps     []step
			last      []string // what fires once the lock has ended
		}{
			{"cancelled", `DELETE FROM loom_timers WHERE key = 'a'`, 1, false, []step{{2, nil, nil}, {1, []string{"b", "c", "d"}, []string{"a"}}, {5, []string{"b", "c", "d"}, []string{"a"}}}, []string{"a"}},
			{"armed again", `UPDATE loom_timers SET fire_at = now() + interval '1 hour' WHERE key = 'a'`, 4, false, []step{{2, nil, nil}, {1, []string{"b", "c", "d"}, []string{"a"}}, {5, []string{"b", "c", "d"}, []string{"a"}}}, []string{"a"}},
			{"two in a row", `SELECT 1 FROM loom_timers WHERE key IN ('a', 'b') FOR UPDATE`, 4, false, []step{{2, nil, nil}, {1, []string{"c", "d"}, []string{"a", "b"}}, {5, []string{"c", "d"}, []string{"a", "b"}}}, []string{"a", "b"}},
			// The lock on c is found when b has fired, and holds up d as long.
			{"two in a lane of a whole aggregate", `DELETE FROM loom_timers WHERE key IN ('a', 'c')`, 1, true, []step{{2, nil, nil}, {1, []string{"b"}, []string{"a"}}, {2, []string{"b"}, []string{"a"}}, {1, []string{"b", "d"}, []string{"a", "c"}}, {5, []string{"b", "d"}, []string{"a", "c"}}}, []string{"a", "c"}},
		} {
			t.Run(is.name, func(t *testing.T) {
				r := newLockedRig(t, store.Another(t), is.slots, is.wide)
				tx := r.holds(is.sql)
				r.polls()
				var ran []string
				for _, s := range is.steps {
					r.passes(s.polls)
					r.log.want(t, s.ran...)
					r.warned(s.passed...)
					ran = s.ran
				}
				if err := tx.Rollback(t.Context()); err != nil {
					t.Fatal(err)
				}
				r.passes(1)
				r.log.want(t, slices.Concat(ran, is.last)...)
				if n := countResource(t, r.c, `SELECT count(*) FROM loom_timers`); n != 0 {
					t.Errorf("%d timers are left", n)
				}
			})
		}
	})
}

// Whatever lock on its row stops the claim of a timer, that timer is passed over after 30 seconds: also one that others may share.
func TestASharedLockIsPassedLikeAnyOther(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if !store.Postgres() {
			return // it has one writer, and no locked rows
		}
		for _, lock := range []string{"FOR KEY SHARE", "FOR SHARE", "FOR NO KEY UPDATE", "FOR UPDATE"} {
			t.Run(lock, func(t *testing.T) {
				r := newLockedRig(t, store.Another(t), 1, false)
				tx := r.holds(`SELECT 1 FROM loom_timers WHERE key = 'a' ` + lock)
				r.polls()
				r.passes(2)
				r.log.want(t)
				r.warned()
				r.passes(1)
				r.log.want(t, "b", "c", "d")
				r.warned("a")
				r.passes(2)
				if err := tx.Rollback(t.Context()); err != nil {
					t.Fatal(err)
				}
				r.passes(1)
				r.log.want(t, "b", "c", "d", "a")
			})
		}
	})
}

// heldLook keeps the transaction of a look for locked rows open until it may go on.
type heldLook struct {
	Storage
	looked, goesOn chan struct{}
}

type heldRow func(dest ...any) error

func (r heldRow) Scan(dest ...any) error { return r(dest...) }

func (s *heldLook) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	if strings.Contains(sql, "UPDATE loom_timers") || !strings.Contains(sql, "SKIP LOCKED") {
		return s.Storage.QueryRow(ctx, sql, args...)
	}
	return heldRow(func(dest ...any) error {
		defer close(s.looked)
		tx, err := s.Storage.Begin(context.Background())
		if err != nil {
			return err
		}
		if before, ok := ctx.Value(pgBeforeKey{}).(pgBefore); ok {
			if _, err := tx.Exec(context.Background(), before.sql, before.args...); err != nil {
				return errors.Join(err, tx.Rollback(context.Background()))
			}
		}
		err = tx.QueryRow(context.Background(), sql, args...).Scan(dest...)
		go func() {
			<-s.goesOn
			_ = tx.Commit(context.Background())
		}()
		return err
	})
}

// A look locks the row that it finds free, for a moment. Another runner that comes to the lane just then waits for that, and does not
// take the row for one that somebody holds: it has its turn in the same poll.
func TestTwoRunnersThatLookAtOnceLoseNoTurn(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if !store.Postgres() {
			return // it has one writer, and no locked rows
		}
		t.Run("a look and a claim", func(t *testing.T) {
			own := store.Another(t)
			r := newLockedRig(t, own, 1, false)
			other := openTimerTest(t, timerConfig(own), r.clock)
			rows, err := other.timerRows(t.Context(), `key = 'a'`)
			if err != nil || len(rows) != 1 {
				t.Fatal(rows, err)
			}
			look := &heldLook{Storage: other.db, looked: make(chan struct{}), goesOn: make(chan struct{})}
			other.db = look
			done := make(chan struct{})
			go func() {
				defer close(done)
				if locked, free := other.lockedTimers(context.Background(), rows[0]); len(locked) != 0 || free == nil || free.key != "a" {
					t.Errorf("the look found %v locked and %v free", locked, free)
				}
			}()
			select {
			case <-look.looked:
			case <-time.After(30 * time.Second):
				t.Fatal("nothing has looked")
			}
			polled := make(chan struct{})
			ended := make(chan struct{})
			go func() { // the look ends once the claim waits for it, or did not
				defer close(ended)
				defer close(look.goesOn)
				tick := time.NewTicker(time.Millisecond)
				defer tick.Stop()
				for {
					var waits int
					err := r.c.pool.QueryRow(context.Background(), `SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock'`).Scan(&waits)
					if err != nil || waits > 0 {
						return
					}
					select {
					case <-polled:
						return
					case <-tick.C:
					}
				}
			}()
			r.polls()
			close(polled)
			<-ended
			<-done
			r.log.want(t, "a", "b", "c", "d")
		})
		t.Run("two looks at a locked row", func(t *testing.T) {
			own := store.Another(t)
			r := newLockedRig(t, own, 1, false)
			second := timersOf(t, openTimerTest(t, timerConfig(own), r.clock), 1)
			poll := func() {
				t.Helper()
				r.step()
				second.step()
				for len(r.firing)+len(second.firing) > 0 {
					for _, by := range []timersByHand{r.timersByHand, second} {
						if len(by.firing) > 0 {
							by.ends()
						}
					}
				}
			}
			tx := r.holds(`SELECT 1 FROM loom_timers WHERE key = 'a' FOR SHARE`)
			poll()
			for range 2 {
				timerAdvance(t, r.clock, lockedPoll)
				poll()
			}
			r.log.want(t)
			timerAdvance(t, r.clock, lockedPoll)
			poll()
			r.log.want(t, "b", "c", "d")
			if err := tx.Rollback(t.Context()); err != nil {
				t.Fatal(err)
			}
			timerAdvance(t, r.clock, lockedPoll)
			poll()
			r.log.want(t, "b", "c", "d", "a")
		})
	})
}

// A lock that ends in time changes nothing: the order is kept. The next one on the same row has a count of its own, if the
// row was armed again or found unlocked meanwhile. One on a row that is claimed has none before its lease is over.
func TestALockThatEndsKeepsTheOrder(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if !store.Postgres() {
			return // it has one writer, and no locked rows
		}
		const locks = `SELECT 1 FROM loom_timers WHERE key = 'a' FOR UPDATE`
		end := func(t *testing.T, tx Tx, how func(context.Context) error) {
			t.Helper()
			if err := how(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		t.Run("rolled back", func(t *testing.T) {
			r := newLockedRig(t, store.Another(t), 1, false)
			tx := r.holds(`DELETE FROM loom_timers WHERE key = 'a'`)
			r.polls()
			r.passes(2)
			end(t, tx, tx.Rollback)
			r.passes(1)
			r.log.want(t, "a", "b", "c", "d")
			r.warned()
		})
		t.Run("cancelled", func(t *testing.T) {
			r := newLockedRig(t, store.Another(t), 1, false)
			tx := r.holds(`DELETE FROM loom_timers WHERE key = 'a'`)
			r.polls()
			r.passes(2)
			end(t, tx, tx.Commit)
			r.passes(1)
			r.log.want(t, "b", "c", "d")
			r.warned()
		})
		t.Run("armed again, and locked again", func(t *testing.T) {
			r := newLockedRig(t, store.Another(t), 1, false)
			tx := r.holds(`UPDATE loom_timers SET fire_at = fire_at + interval '1 microsecond' WHERE key = 'a'`)
			r.polls()
			r.passes(2)
			end(t, tx, tx.Commit)
			tx = r.holds(locks)
			r.passes(3) // 50 seconds in all, and 20 since the first poll that found it so
			r.log.want(t)
			end(t, tx, tx.Rollback)
			r.passes(1)
			r.log.want(t, "a", "b", "c", "d")
			r.warned()
		})
		t.Run("rolled back after 30 seconds", func(t *testing.T) { // from then on nothing is fired before it
			r := newLockedRig(t, store.Another(t), 1, false, "b")
			tx := r.holds(locks)
			r.polls()
			r.passes(2)
			timerAdvance(t, r.clock, lockedPoll)
			r.step()
			r.ends()
			r.fires("b")
			r.log.gates["b"].reached(t, "the timer behind it")
			end(t, tx, tx.Rollback)
			r.log.gates["b"].release()
			for len(r.firing) > 0 {
				r.ends()
			}
			r.log.want(t, "b")
			r.passes(1)
			r.log.want(t, "b", "a", "c", "d")
			r.warned("a")
		})
		t.Run("claimed and given back, and locked again", func(t *testing.T) {
			own := store.Another(t)
			r := newLockedRig(t, own, 1, false)
			other := openTimerTest(t, timerConfig(own), r.clock)
			tx := r.holds(locks)
			r.polls()
			r.passes(1)
			end(t, tx, tx.Rollback)
			giveBack := claimTimerBy(t, other, "a")
			r.passes(1)
			giveBack()
			tx = r.holds(locks)
			r.passes(3) // 50 seconds in all, and 20 since the first poll that found it so
			r.log.want(t)
			end(t, tx, tx.Rollback)
			r.passes(1)
			r.log.want(t, "a", "b", "c", "d")
			r.warned()
		})
		t.Run("claimed", func(t *testing.T) {
			own := store.Another(t)
			r := newLockedRig(t, own, 1, false)
			other := openTimerTest(t, timerConfig(own), r.clock)
			claimTimerBy(t, other, "a")
			r.holds(locks)
			r.polls()
			r.passes(6)
			r.log.want(t)
			r.warned()
			r.passes(int(timerLease/lockedPoll) - 6 + 2) // until the lease is over the command may be under way
			r.log.want(t)
			r.passes(1)
			r.log.want(t, "b", "c", "d")
			r.warned("a")
		})
	})
}

// A unit of work cancels a due timer, and its next command waits until a later one of the same instance has fired. In v0.223.0
// that fired at once. Neither gets on without the other, so a wait without a bound would never end.
func TestACommandMayWaitBehindTheTimerItCancels(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if !store.Postgres() {
			return // it has one writer: nothing fires beside a transaction
		}
		for _, reacts := range []bool{false, true} {
			t.Run(map[bool]string{false: "a command", true: "a process"}[reacts], func(t *testing.T) {
				own := store.Another(t)
				clock := faultschedule.NewClock(timerTestStart)
				fired, waits := make(chan struct{}), make(chan struct{})
				log := &noteLog{}
				cfg := timerConfig(own)
				cfg.DB = timerPool(t, own, 10)
				cfg.Registry.Aggregates[0].Commands = append(cfg.Registry.Aggregates[0].Commands, &CommandDef{
					Name: "ReadLease", New: func() Command { return &sharedCommand{} },
					Handle: func(ctx context.Context, _ AggregateState, _ Command) ([]any, error) {
						close(waits)
						defer clock.Park(ctx, false)()
						select {
						case <-fired:
							return nil, nil
						case <-ctx.Done():
							return nil, ctx.Err()
						}
					},
				})
				note := timerNoteTo(t, func(name string) error {
					log.mu.Lock()
					defer log.mu.Unlock()
					if log.ran = append(log.ran, name); name == "b" {
						close(fired)
					}
					return nil
				})
				unit := func() []Command { return []Command{WithKey(CancelTimer(note("a")), "a"), sharedRead()} }
				done := make(chan error, 1)
				if reacts {
					cfg.Registry.Events = append(cfg.Registry.Events, &EventDef{Name: "LeaseRead", SchemaVersion: 1, New: func() any { return &sharedEvent{} }})
					ask := &CommandDef{Name: "NoteLease", New: func() Command { return &intentCommand{} }, Emits: []string{"LeaseRead"},
						Handle: func(context.Context, AggregateState, Command) ([]any, error) { return []any{&sharedEvent{}}, nil }}
					cfg.Registry.Aggregates[0].Commands[0] = ask
					cfg.Registry.Processes = []*ReactorDef{{Name: "cancels", Events: []string{"LeaseRead"}, From: FromOrigin,
						React: func(context.Context, *Event) ([]Command, error) { return unit(), nil }}}
				}
				c := openTimerTest(t, cfg, clock)
				const due = 10 * time.Minute
				for i, name := range []string{"a", "b"} {
					timerSchedule(t, c, note(name), timerTestStart.Add(due+time.Duration(i)*time.Second), name)
				}
				t.Cleanup(func() {
					if err := c.Close(context.Background()); err != nil {
						t.Error(err)
					}
				})
				if err := c.Start(context.Background(), lockedPoll); err != nil {
					t.Fatal(err)
				}
				go func() {
					cmds := []Command{noteLease()}
					if !reacts {
						cmds = unit()
					}
					done <- c.Dispatch(t.Context(), cmds...)
				}()
				goesOn := func(what string, ch <-chan struct{}) {
					t.Helper()
					eventually(t, what, func() bool {
						select {
						case <-ch:
							return true
						default:
							timerAdvance(t, clock, time.Second)
							return false
						}
					})
				}
				goesOn("the unit of work to begin", waits)
				if clock.Now().After(timerTestStart.Add(due)) {
					t.Fatal("the unit of work began too late")
				}
				timerAdvance(t, clock, timerTestStart.Add(due).Sub(clock.Now()))
				goesOn("the timer behind the cancelled one", fired)
				if err := <-done; err != nil {
					t.Fatal(err)
				}
				eventually(t, "the unit of work to be committed", func() bool {
					timerAdvance(t, clock, time.Second)
					return countResource(t, c, `SELECT count(*) FROM loom_timers`) == 0
				})
				log.want(t, "b")
			})
		}
	})
}

// However many rows are locked, no more are counted than there is room for, and a read that failed forgets none.
func TestLockedTimersAreCountedToALimit(t *testing.T) {
	b := newTimerBacklog(func(bool) bool { return true }, 1, timerSizes{timerPage, timerLaneRows, timerLanesFew})
	rows := func(lane string, n int) (rows []timerRow) {
		for i := range n {
			rows = append(rows, timerRow{key: fmt.Sprint(lane, i), lane: lane, at: timerTestStart})
		}
		return rows
	}
	meets := func(lane string, n int, after time.Duration) bool {
		q := b.queue(lane)
		q.had(lane)
		b.settle(q)
		return b.meets(q, rows(lane, n), timerTestStart.Add(after))
	}
	if meets("one", 2, 0) || meets("one", 2, timerLockedWait-1) {
		t.Fatal("too early")
	}
	b.reset()
	if !meets("one", 2, timerLockedWait) {
		t.Fatal("the count was lost")
	}
	if meets("one", 3, timerLockedWait) {
		t.Fatal("a new one has a count of its own")
	}
	if meets("many", timerLockedRows+1, 0) || meets("many", timerLockedRows+1, 2*timerLockedWait) {
		t.Fatal("more than are counted")
	}
	if b.locked != timerLockedRows {
		t.Fatalf("%d are counted, want %d", b.locked, timerLockedRows)
	}
	if meets("many", 0, 0) || !meets("one", 3, 2*timerLockedWait) || b.locked != 3 {
		t.Fatalf("%d are counted, want 3", b.locked)
	}
}

// askedStorage keeps the queries that were sent through a Storage.
type askedStorage struct {
	Storage
	asked []rowRecorder
}

func (s *askedStorage) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	s.asked = append(s.asked, rowRecorder{sql: sql, args: args})
	return s.Storage.Query(ctx, sql, args...)
}

func (s *askedStorage) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	s.asked = append(s.asked, rowRecorder{sql: sql, args: args})
	return s.Storage.QueryRow(ctx, sql, args...)
}

// Only a lane with a locked row has more to ask, and that reads the lane alone too, however many timers are due.
func TestAClaimPastALockedTimerReadsItsLaneAlone(t *testing.T) {
	const timers = 5000
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if !store.Postgres() {
			return // it has one writer, and no locked rows
		}
		others := regexp.MustCompile(`Seq Scan on loom_timers`)
		for _, instances := range []int{1, timers} {
			c := openCloseTest(t, timerConfig(store.Another(t)))
			timerBacklogOf(t, c, timers, instances, nowUTC().Add(-time.Hour))
			execResource(t, c, `ANALYZE loom_timers`)
			rows, err := c.timerRows(t.Context(), `key IN ('n1', 'n2') ORDER BY fire_at`)
			if err != nil || len(rows) != 2 {
				t.Fatal(rows, err)
			}
			rec := &rowRecorder{Storage: c.db}
			c.db = rec
			_, _, _ = c.claimTimer(t.Context(), rows[1], nil, nil)
			usual := rec.sql
			rows[1].over = rows[:1]
			_, _, _ = c.claimTimer(t.Context(), rows[1], nil, nil)
			c.db = rec.Storage
			if locks := func(sql string) int { return strings.Count(sql, "FOR UPDATE SKIP LOCKED") }; locks(usual) != 1 || locks(rec.sql) != 2 {
				t.Errorf("the usual claim is\n%s\nand past a locked row it is\n%s", usual, rec.sql)
			}
			asks := &askedStorage{Storage: c.db}
			c.db = asks
			locked, free := c.lockedTimers(t.Context(), rows[0])
			c.db = asks.Storage
			if len(locked) != 0 || free == nil || free.key != "n1" || len(asks.asked) != 3 {
				t.Fatal(locked, free, len(asks.asked))
			}
			for i, q := range append(asks.asked, *rec) {
				index := "loom_timers_lane"
				if i == 1 { // the free row, which is read by its key
					index = "loom_timers_pkey"
				}
				plan := explainLines(t, c.db, 0, `EXPLAIN `+q.sql, q.args...)
				if others.MatchString(plan) || !strings.Contains(plan, index) {
					t.Errorf("%d instances: the plan is\n%s", instances, plan)
				}
			}
		}
	})
}
