package loom

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
)

// One statement removes the timer that has fired and claims the next one of its
// lane. A dispatch that cancels both at that moment holds the first and then wants
// the second, so the statement may not hold the second while it waits.
func TestAHandOverDoesNotBlockACancel(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if !store.Postgres() {
			t.Skip("SQLite has one writer")
		}
		c := openCloseTest(t, timerConfig(store))
		note := timerNoteTo(t, func(string) error { return nil })
		past := nowUTC().Add(-time.Hour)
		timerSchedule(t, c, note("a"), past, "a")
		timerSchedule(t, c, note("b"), past.Add(time.Second), "b")
		rows, err := c.timerRows(t.Context(), "fire_at <= now() ORDER BY fire_at")
		if err != nil || len(rows) != 2 {
			t.Fatal(rows, err)
		}
		a, ok, err := c.claimTimer(t.Context(), rows[0], nil, nil)
		if !ok || err != nil {
			t.Fatal(ok, err)
		}

		tx, err := c.pool.Begin(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(context.Background())
		if _, err := tx.Exec(t.Context(), `DELETE FROM loom_timers WHERE key='a'`); err != nil {
			t.Fatal(err)
		}
		type claimed struct {
			ok  bool
			err error
		}
		next := make(chan claimed, 1)
		go func() {
			_, ok, err := c.claimTimer(context.Background(), rows[1], nil, &a)
			next <- claimed{ok, err}
		}()
		for waits := 0; waits == 0; {
			if err := c.pool.QueryRow(t.Context(), `SELECT count(*) FROM pg_stat_activity
				WHERE datname=current_database() AND wait_event_type='Lock'`).Scan(&waits); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := tx.Exec(t.Context(), `DELETE FROM loom_timers WHERE key='b'`); err != nil {
			t.Error("the second cancel:", err)
		}
		if err := tx.Commit(t.Context()); err != nil {
			t.Error(err)
		}
		if got := <-next; got.err != nil || got.ok {
			t.Errorf("a cancelled timer was claimed: %v, %v", got.ok, got.err)
		}
	})
}

// A stop can come while the claim of a timer is on its way to PostgreSQL. The timer
// is given back then, and does not wait for the end of a lease that nobody has.
func TestAStopLeavesNoTimerClaimed(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if !store.Postgres() {
			t.Skip("a claim on SQLite ends with its process")
		}
		notes := make([]func(string) Command, 200) // a lane each
		for i := range notes {
			notes[i] = timerNoteTo(t, func(string) error { return nil })
		}
		for stop := range 20 {
			cfg := timerConfig(store)
			cfg.DB = timerPool(t, store, 10)
			cfg.TimerConcurrency = 4 * (stop % 2) // one at a time, or side by side
			c := openCloseTest(t, cfg)
			if _, err := c.db.Exec(t.Context(), `DELETE FROM loom_timers`); err != nil {
				t.Fatal(err)
			}
			past := nowUTC().Add(-time.Hour)
			var due []Command
			for i := range 1000 {
				due = append(due, WithKey(At(notes[i%len(notes)]("n"), past.Add(time.Duration(i)*time.Millisecond)), fmt.Sprint(i)))
			}
			if err := c.Dispatch(t.Context(), due...); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if err := c.Start(ctx, timerTestPoll); err != nil {
				t.Fatal(err)
			}
			for left := 1000; left > 950; {
				if err := store.DB.QueryRow(t.Context(), `SELECT count(*) FROM loom_timers`).Scan(&left); err != nil {
					t.Fatal(err)
				}
			}
			time.Sleep(time.Duration(stop) * 200 * time.Microsecond) // another moment each time
			cancel()
			if err := c.Close(t.Context()); err != nil {
				t.Fatal(err)
			}
			var claimed int
			if err := store.DB.QueryRow(t.Context(), `SELECT count(*) FROM loom_timers WHERE fire_at > now()`).Scan(&claimed); err != nil {
				t.Fatal(err)
			}
			if claimed > 0 {
				t.Errorf("stop %d left %d timers claimed", stop, claimed)
			}
			cfg.DB.Close() // or the connections of all 20 are open at the end
		}
	})
}

// refusedHandOver is a store that fails the next hand-over, with nothing done.
type refusedHandOver struct {
	Storage
	once sync.Once
}

// handsOver says whether a query deletes a timer that has fired and claims the next one.
func handsOver(ctx context.Context) bool {
	before, _ := ctx.Value(pgBeforeKey{}).(pgBefore)
	return strings.Contains(before.sql, "WITH fired AS")
}

type refusedRow struct{}

func (refusedRow) Scan(...any) error { return errors.New("the connection was lost") }

func (s *refusedHandOver) QueryRow(ctx context.Context, sql string, args ...any) (row ScanRow) {
	if handsOver(ctx) {
		s.once.Do(func() { row = refusedRow{} })
	}
	if row != nil {
		return row
	}
	return s.Storage.QueryRow(ctx, sql, args...)
}

// The timer that was handed over from has fired, whatever becomes of the next one.
func TestAFailedHandOverFiresNothingTwice(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if !store.Postgres() {
			t.Skip("SQLite hands nothing over")
		}
		c := openCloseTest(t, timerConfig(store))
		refused := &refusedHandOver{Storage: c.db}
		c.db = refused
		var mu sync.Mutex
		var ran []string
		all := make(chan struct{})
		note := timerNoteTo(t, func(name string) error {
			mu.Lock()
			defer mu.Unlock()
			if ran = append(ran, name); name == "c" {
				close(all)
			}
			return nil
		})
		past := nowUTC().Add(-time.Hour)
		for i, name := range []string{"a", "b", "c"} {
			timerSchedule(t, c, note(name), past.Add(time.Duration(i)*time.Second), name)
		}
		if err := c.Start(context.Background(), 20*time.Millisecond); err != nil {
			t.Fatal(err)
		}
		select {
		case <-all:
		case <-time.After(30 * time.Second):
			t.Error("not all have fired")
		}
		if err := c.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
		refused.once.Do(func() { t.Error("nothing was handed over") })
		mu.Lock()
		defer mu.Unlock()
		if !slices.Equal(ran, []string{"a", "b", "c"}) {
			t.Errorf("ran %v", ran)
		}
	})
}

// A command that has committed as its runner stops is not to run again.
func TestAFiredTimerIsRemovedAfterTheStop(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		c := openCloseTest(t, timerConfig(store))
		note := timerNoteTo(t, func(string) error { return nil })
		timerSchedule(t, c, note("a"), nowUTC().Add(-time.Hour), "a")
		rows, err := c.timerRows(t.Context(), "fire_at <= now()")
		if err != nil || len(rows) != 1 {
			t.Fatal(rows, err)
		}
		hold, err := c.holdTimer(t.Context(), rows[0])
		if err != nil {
			t.Fatal(err)
		}
		defer hold.end(true)
		a, ok, err := c.claimTimer(t.Context(), rows[0], hold, nil)
		if !ok || err != nil {
			t.Fatal(ok, err)
		}
		stopped, stop := context.WithCancel(t.Context())
		stop()
		if err := c.settleFired(stopped, a, nil); err != nil {
			t.Error(err)
		}
		if rows, err := c.timerRows(t.Context(), "true"); err != nil || len(rows) != 0 {
			t.Errorf("left %+v, %v", rows, err)
		}
	})
}

// A statement that only waits has no limit while the runner runs.
func TestPastStop(t *testing.T) {
	ctx, stop := context.WithCancel(t.Context())
	past, cancel := pastStop(ctx, time.Hour)
	if _, limited := past.Deadline(); limited || past.Err() != nil {
		t.Error("it has a limit before the stop")
	}
	stop()
	if past.Err() != nil {
		t.Error("the stop cut it off")
	}
	cancel()
	if past.Err() == nil {
		t.Error("it goes on after its end")
	}

	past, cancel = pastStop(ctx, time.Millisecond) // one that has stopped before
	defer cancel()
	select {
	case <-past.Done():
	case <-time.After(30 * time.Second):
		t.Error("it goes on after the grace")
	}
}

// Whoever writes to a fired row can keep it for long. The lease of the next one counts from
// when that one is granted, and not from when it was asked for.
func TestAHandedOverLeaseIsWhole(t *testing.T) {
	const holds, slack = 3 * time.Second, 1500 * time.Millisecond // the clock may step meanwhile
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		c := openCloseTest(t, timerConfig(store.Own(t)))
		log := &noteLog{}
		note := log.note(t, "first", "second")
		past := nowUTC().Add(-time.Hour)
		timerSchedule(t, c, note("first"), past, "first")
		timerSchedule(t, c, note("second"), past.Add(time.Second), "second")
		r := timersOf(t, c, 1)
		defer log.gates["second"].release()
		defer log.gates["first"].release()
		r.step()
		r.fires("first")
		log.gates["first"].reached(t, "the first timer")

		tx, err := c.db.Begin(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(context.Background())
		if _, err := tx.Exec(t.Context(), `UPDATE loom_timers SET created_at=created_at WHERE key='first'`); err != nil {
			t.Fatal(err)
		}
		if store.Postgres() {
			log.gates["first"].release()
			r.ends() // it asks for the second one now
			// real time: a lease on PostgreSQL is of the server's clock
			time.Sleep(holds)
			if err := tx.Rollback(t.Context()); err != nil {
				t.Fatal(err)
			}
		} else { // the only writer waits before it can commit
			// real time: so is this wait for the store
			time.Sleep(holds)
			if err := tx.Rollback(t.Context()); err != nil {
				t.Fatal(err)
			}
			log.gates["first"].release()
			r.ends()
		}
		log.gates["second"].reached(t, "the second timer")
		if left := time.Until(r.dueAt("second")); left < timerLease-slack {
			t.Errorf("its lease has %s left of %s", left, timerLease)
		}
		log.gates["second"].release()
		r.ends()
		r.untilIdle()
		log.want(t, "first", "second")
	})
}

// Each hand-over looks for what goes before the next timer as the first claim did, whatever
// happened to the lane in between.
func TestAHandOverKeepsTheOrder(t *testing.T) {
	type rig struct {
		c, other *Client
		note     func(string) Command
		at       func(n int) time.Time
	}
	cases := map[string]struct {
		before, meanwhile func(t *testing.T, r *rig)
		want              bool // the third one is claimed after the second
	}{
		"nothing": {want: true},
		"one was given back": {before: func(t *testing.T, r *rig) {
			timerSchedule(t, r.c, r.note("back"), r.at(0), "back")
			claimTimerBy(t, r.other, "back")()
			execResource(t, r.c, `UPDATE loom_timers SET fire_at=$1 WHERE key='back'`, r.at(5))
		}},
		"one is armed late": {meanwhile: func(t *testing.T, r *rig) {
			timerSchedule(t, r.other, r.note("late"), r.at(0), "late")
		}},
		"the fired one is armed again, and another instance goes on": {meanwhile: func(t *testing.T, r *rig) {
			timerSchedule(t, r.other, r.note("second"), nowUTC().Add(time.Hour), "second")
			timerSchedule(t, r.other, r.note("late"), r.at(0), "late")
			claimTimerBy(t, r.other, "late")
		}},
		"a schedule turns to it": {before: func(t *testing.T, r *rig) {
			elsewhere := timerNoteTo(t, func(string) error { return nil })
			r.other.reg.Schedules = []*ScheduleDef{{Name: "tick", Every: time.Hour, New: func() Command { return elsewhere("tick") }}}
			if err := r.other.ensureSchedules(t.Context()); err != nil {
				t.Fatal(err)
			}
			claimTimerBy(t, r.other, scheduleKeyPrefix+"tick")()
		}, meanwhile: func(t *testing.T, r *rig) {
			r.other.reg.Schedules[0].New = func() Command { return r.note("tick") }
			if err := r.other.ensureSchedules(t.Context()); err != nil {
				t.Fatal(err)
			}
			execResource(t, r.c, `UPDATE loom_timers SET fire_at=$1 WHERE key=$2`, r.at(5), scheduleKeyPrefix+"tick")
		}},
	}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if !store.Postgres() {
			t.Skip("SQLite hands nothing over")
		}
		for name, tc := range cases {
			t.Run(name, func(t *testing.T) {
				store, start := store.Another(t), nowUTC().Add(-time.Hour)
				r := &rig{openCloseTest(t, timerConfig(store)), openCloseTest(t, timerConfig(store)), timerNoteTo(t, func(string) error { return nil }),
					func(n int) time.Time { return start.Add(time.Duration(n) * time.Second) }}
				if tc.before != nil {
					tc.before(t, r)
				}
				var due []timerRow
				for i, name := range []string{"first", "second", "third"} {
					timerSchedule(t, r.c, r.note(name), r.at([]int{1, 2, 9}[i]), name)
					rows, err := r.c.timerRows(t.Context(), `key=$2`, name)
					if err != nil || len(rows) != 1 {
						t.Fatal(rows, err)
					}
					due = append(due, rows[0])
				}
				first, ok, err := r.c.claimTimer(t.Context(), due[0], nil, nil)
				if !ok || err != nil {
					t.Fatal(ok, err)
				}
				second, ok, err := r.c.claimTimer(t.Context(), due[1], nil, &first)
				if !ok || err != nil {
					t.Fatal(ok, err)
				}
				if tc.meanwhile != nil {
					tc.meanwhile(t, r)
				}
				if _, ok, err := r.c.claimTimer(t.Context(), due[2], nil, &second); ok != tc.want || err != nil {
					t.Errorf("the third one is claimed: %t, %v", ok, err)
				}
				if n := countResource(t, r.c, `SELECT count(*) FROM loom_timers WHERE key IN ('first', 'second') AND fire_at < now() + interval '10 minutes'`); n > 0 {
					t.Errorf("%d fired timers are left", n)
				}
			})
		}
	})
}

// renotedNote has the JSON of a timerNote, and is another command.
type renotedNote struct{ timerNote }

func (*renotedNote) LoomCommand() string { return "Renoted" }

// A key can be armed again for the very microsecond at which the lease of its claim ends, also with a
// command that reads the same. That is a new firing: whatever ends the earlier one leaves it alone.
func TestATimerArmedAgainForTheEndOfItsLease(t *testing.T) {
	ends := map[string]func(*testing.T, *Client, dueTimer){
		"recorded": func(t *testing.T, c *Client, d dueTimer) {
			if err := c.deleteClaimed(t.Context(), c.db, d); err != nil {
				t.Fatal(err)
			}
		},
		"given back": func(t *testing.T, c *Client, d dueTimer) {
			if !c.releaseTimer(d) {
				t.Error("it was not given back")
			}
		},
		"handed over": func(t *testing.T, c *Client, d dueTimer) {
			next, err := c.timerRows(t.Context(), `key='next'`)
			if err != nil || len(next) != 1 {
				t.Fatal(next, err)
			}
			if _, ok, err := c.claimTimer(t.Context(), next[0], nil, &d); err != nil || !ok {
				t.Fatalf("the next one was not claimed: %v", err)
			}
		},
	}
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		c := openCloseTest(t, handConfig(store.Own(t), "Renoted", func() Command { return &renotedNote{} }))
		for how, end := range ends {
			if how == "handed over" && !store.Postgres() {
				continue // it records and claims in two statements
			}
			note := *timerNoteTo(t, func(string) error { return nil })("note").(*timerNote)
			for name, again := range map[string]Command{"the same command": &note, "another command": &renotedNote{note}} {
				t.Run(how+", "+name, func(t *testing.T) {
					execResource(t, c, `DELETE FROM loom_timers`)
					past := nowUTC().Add(-time.Hour)
					timerSchedule(t, c, &note, past, "key")
					timerSchedule(t, c, &note, past.Add(time.Second), "next")
					rows, err := c.timerRows(t.Context(), `key='key'`)
					if err != nil || len(rows) != 1 {
						t.Fatal(rows, err)
					}
					hold, err := c.holdTimer(t.Context(), rows[0])
					if err != nil {
						t.Fatal(err)
					}
					defer hold.end(true)
					d, ok, err := c.claimTimer(t.Context(), rows[0], hold, nil)
					if err != nil || !ok {
						t.Fatalf("it was not claimed: %v", err)
					}
					timerSchedule(t, c, again, d.leasedAt, "key")
					end(t, c, d)
					var kind string
					var at time.Time
					if err := c.db.QueryRow(t.Context(), `SELECT command_type, fire_at FROM loom_timers WHERE key='key'`).Scan(&kind, &at); err != nil {
						t.Fatalf("the new firing: %v", err)
					}
					if want := d.leasedAt.Truncate(time.Microsecond); kind != again.LoomCommand() || !at.Equal(want) {
						t.Errorf("it is %s at %s, want %s at %s", kind, at, again.LoomCommand(), want)
					}
				})
			}
		}
	})
}

// claimsAlone counts the claims that no fired timer was deleted with.
type claimsAlone struct {
	Storage
	n atomic.Int64
}

func (s *claimsAlone) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	if strings.Contains(sql, "UPDATE loom_timers t SET fire_at") && !handsOver(ctx) {
		s.n.Add(1)
	}
	return s.Storage.QueryRow(ctx, sql, args...)
}

// With one slot a fire goes on with whichever instance has its turn, so that each of its timers takes no more
// round trips than in v0.223.0. The instances still take turns, each keeps its due order, and a function between them has its turn too.
func TestOneSlotGoesFromInstanceToInstance(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if !store.Postgres() {
			return // SQLite hands nothing over
		}
		const instances, each = 4, 10
		cfg := timerConfig(store)
		cfg.TimerConcurrency = 1
		c := openCloseTest(t, cfg)
		alone := &claimsAlone{Storage: c.db}
		c.db = alone
		var mu sync.Mutex
		var ran []string
		runs := func(name string) error {
			mu.Lock()
			defer mu.Unlock()
			ran = append(ran, name)
			return nil
		}
		past := nowUTC().Add(-time.Hour)
		for i := range instances {
			note := timerNoteTo(t, runs)
			for n := range each {
				name := fmt.Sprintf("%d %d", i, n)
				timerSchedule(t, c, note(name), past.Add(time.Duration(i*each+n)*time.Second), name)
			}
		}
		if err := c.Every("function", time.Hour, func(context.Context) error { return runs("function") }); err != nil {
			t.Fatal(err)
		}
		startCloseTest(t, c)
		eventually(t, "all to have fired", func() bool {
			return countResource(t, c, `SELECT count(*) FROM loom_timers WHERE key NOT LIKE '`+scheduleKeyPrefix+`%'`) == 0
		})
		if err := c.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		defer mu.Unlock()
		next := map[int]int{}
		last := -1
		for _, name := range ran {
			if name == "function" {
				continue
			}
			var i, n int
			if _, err := fmt.Sscan(name, &i, &n); err != nil {
				t.Fatal(err)
			}
			if n != next[i] {
				t.Fatalf("instance %d fires %d, want %d: %q", i, n, next[i], ran)
			}
			if i == last {
				t.Fatalf("instance %d has two turns in a row: %q", i, ran)
			}
			next[i]++
			last = i
		}
		if len(ran) != instances*each+1 {
			t.Errorf("%d have run, want %d: %q", len(ran), instances*each+1, ran)
		}
		if n := alone.n.Load(); n > 5 {
			t.Errorf("%d claims in a round trip of their own", n)
		}
	})
}

// Writing the schedules takes a slot. None is free as long as timers are due, since a fire goes on with the
// next one. So once the schedules are to be written, the first fire to end leaves its slot to that.
func TestSchedulesAreWrittenWhileTimersAreAlwaysDue(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, slots := range []int{1, 2} {
			t.Run(fmt.Sprintf("%d slots", slots), func(t *testing.T) {
				c := openCloseTest(t, timerConfig(store.Another(t)))
				if err := c.Every("function", time.Hour, func(context.Context) error { return nil }); err != nil {
					t.Fatal(err)
				}
				const each = 6
				past := nowUTC().Add(-time.Hour)
				for i := range slots { // a backlog for each slot
					note := timerNoteTo(t, func(string) error { return nil })
					for n := range each {
						name := fmt.Sprintf("%d %d", i, n)
						timerSchedule(t, c, note(name), past.Add(time.Duration(n)*time.Second), name)
					}
				}
				written := func() bool {
					return countResource(t, c, `SELECT count(*) FROM loom_timers WHERE key = $1`, scheduleKeyPrefix+"function") == 1
				}
				r := timersOf(t, c, slots)
				r.step()
				full := len(r.firing) == slots // on SQLite commands have one slot
				if !full && store.Postgres() {
					t.Fatalf("%d timers fire, want %d", len(r.firing), slots)
				}
				r.unwritten = true
				r.refill()
				if written() == full {
					t.Fatalf("with %d of %d slots taken, written: %t", len(r.firing), slots, !full)
				}
				r.ends()
				if !written() {
					t.Fatal("the schedules have no turn")
				}
				if n := countResource(t, c, `SELECT count(*) FROM loom_timers`); n < slots*each-slots {
					t.Fatalf("only %d timers were left", n)
				}
			})
		}
	})
}

// handOver is a fire whose command, a, has run, and that asks for the next timer.
type handOver struct {
	r timersByHand
	c *Client
	f timerFired
}

// answer is what the runner says to that. The fire has yet to be told.
func (h handOver) answer() *timerRow {
	answer := make(chan *timerRow, 1)
	h.r.finished(timerFired{row: h.f.row, next: answer})
	return <-answer
}

// countedHandOvers counts the statements that claim the next timer.
type countedHandOvers struct {
	Storage
	n atomic.Int64
}

func (s *countedHandOvers) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	if handsOver(ctx) {
		s.n.Add(1)
	}
	return s.Storage.QueryRow(ctx, sql, args...)
}

// A fire that asks for the next timer runs on the newest build. If that is no longer so when the answer is given, when it is taken
// or once the next one is claimed, the next one is the newer build's: it is due in the store, unclaimed, and not forgotten here,
// should that build go again.
func TestASupersededRunnerTakesNoOtherTimer(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if !store.Postgres() {
			return // it hands nothing over
		}
		for when, supersede := range map[string]func(*testing.T, handOver){
			"before the answer": func(t *testing.T, h handOver) {
				h.c.superseded.Store(true)
				next := h.answer()
				h.f.next <- next
				if next != nil {
					t.Fatalf("a superseded runner handed over %q", next.key)
				}
			},
			"after the answer": func(t *testing.T, h handOver) {
				next := h.answer()
				h.c.superseded.Store(true)
				h.f.next <- next
				if next == nil || next.key != "b" {
					t.Fatalf("handed over %+v, want b", next)
				}
			},
			"while the claim waits": func(t *testing.T, h handOver) {
				tx, err := h.c.db.Begin(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Rollback(context.Background())
				if _, err := tx.Exec(t.Context(), `SELECT 1 FROM loom_timers WHERE key = 'a' FOR UPDATE`); err != nil {
					t.Fatal(err)
				}
				h.r.finished(h.f)
				eventually(t, "the claim to wait for the timer that fired", func() bool { return locksWaited(t, h.c) > 0 })
				h.c.superseded.Store(true)
			},
		} {
			for _, sameLane := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s, of the same instance %t", when, sameLane), func(t *testing.T) {
					c := openCloseTest(t, timerConfig(store.Another(t)))
					claims := &countedHandOvers{Storage: c.db}
					c.db = claims
					var mu sync.Mutex
					var ran []string
					record := func(name string) error {
						mu.Lock()
						defer mu.Unlock()
						ran = append(ran, name)
						return nil
					}
					want := func(names ...string) {
						t.Helper()
						mu.Lock()
						defer mu.Unlock()
						if !slices.Equal(ran, names) {
							t.Fatalf("ran %q, want %q", ran, names)
						}
					}
					first, second := timerNoteTo(t, record), timerNoteTo(t, record)
					if sameLane {
						second = first
					}
					due := nowUTC().Add(-time.Hour).Truncate(time.Microsecond)
					timerSchedule(t, c, first("a"), due, "a")
					timerSchedule(t, c, second("b"), due.Add(time.Second), "b")
					r := timersOf(t, c, 1)
					took := func() timerFired {
						t.Helper()
						select {
						case f := <-r.done:
							return f
						case <-time.After(30 * time.Second):
							t.Fatal("the fire says nothing")
							return timerFired{}
						}
					}
					r.step()
					f := took()
					if f.next == nil || f.row.key != "a" {
						t.Fatalf("%+v does not ask for the next timer", f)
					}
					supersede(t, handOver{r: r, c: c, f: f})
					f = took()
					if f.err != nil || f.next != nil {
						t.Fatalf("the fire goes on, or failed: %+v", f)
					}
					r.finished(f)
					want("a")
					if n := claims.n.Load(); (n == 0) == (when == "while the claim waits") {
						t.Fatalf("%d claims of the next timer", n)
					}
					r.fires()
					if n := countResource(t, c, `SELECT count(*) FROM loom_timers`); n != 1 || !r.dueAt("b").Equal(due.Add(time.Second)) {
						t.Fatalf("%d timers are left, and b is due at %s", n, r.dueAt("b"))
					}
					c.superseded.Store(false)
					r.untilIdle()
					want("a", "b")
				})
			}
		}
	})
}

// locksWaited is how many statements in the client's database wait for a lock.
func locksWaited(t *testing.T, c *Client) (n int) {
	t.Helper()
	if err := c.pool.QueryRow(t.Context(), `SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock'`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}
