package loom

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/faultschedule"
	"github.com/google/uuid"
)

// timersByHand is a timer runner that the test drives, so that it can look at
// what is claimed between two steps.
type timersByHand struct {
	*timerRunner
	t *testing.T
}

func timersOf(t *testing.T, c *Client, limit int) timersByHand {
	r := timersByHand{c.newTimerRunner(limit), t}
	t.Cleanup(func() { // the gates are open by now
		r.stopped = true
		for len(r.firing) > 0 {
			r.finished(<-r.done)
		}
	})
	return r
}

// step is one poll.
func (r timersByHand) step() {
	r.t.Helper()
	r.poll()
	r.refill()
}

func (r timersByHand) refill() {
	r.t.Helper()
	if err := r.fillAll(r.t.Context()); err != nil {
		r.t.Fatal(err)
	}
}

// ends waits for one fire to end, and starts what may start then.
func (r timersByHand) ends() timerFired {
	r.t.Helper()
	select {
	case f := <-r.done:
		if f.err != nil {
			r.t.Fatal(f.err)
		}
		r.finished(f)
		if f.next != nil && r.firing[f.row.key].key != "" {
			return r.ends() // no other row was handed to it
		}
		r.refill()
		return f
	case <-time.After(30 * time.Second):
		r.t.Fatal("no fire ended")
		return timerFired{}
	}
}

// readOne reads the only row that is due, and has the runner take it.
func (r timersByHand) readOne() timerRow {
	r.t.Helper()
	r.read(r.t.Context())
	if err := r.took(<-r.pages); err != nil {
		r.t.Fatal(err)
	}
	row, ok := r.next()
	if _, more := r.next(); !ok || more {
		r.t.Fatalf("read %+v, %t, and more: %t", row, ok, more)
	}
	return row
}

func (r timersByHand) fires(want ...string) {
	r.t.Helper()
	got := make([]string, 0, len(r.firing))
	for key := range r.firing {
		got = append(got, key)
	}
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		r.t.Fatalf("firing %q, want %q", got, want)
	}
}

func (r timersByHand) dueAt(key string) time.Time {
	r.t.Helper()
	var at time.Time
	if err := r.c.db.QueryRow(r.t.Context(), `SELECT fire_at FROM loom_timers WHERE key=$1`, key).Scan(&at); err != nil {
		r.t.Fatalf("%s: %v", key, err)
	}
	return at
}

// noteLog has commands to one instance write down that they ran, once their
// gate is open, and that no two of them ran at once.
type noteLog struct {
	mu      sync.Mutex
	running int
	ran     []string
	gates   map[string]*closeGate
}

func (l *noteLog) note(t *testing.T, gated ...string) func(name string) Command {
	l.gates = map[string]*closeGate{}
	for _, name := range gated {
		l.gates[name] = newCloseGate(t)
	}
	return timerNoteTo(t, func(name string) error {
		l.mu.Lock()
		if l.running++; l.running > 1 {
			t.Errorf("%s runs beside another command to the same instance", name)
		}
		l.ran = append(l.ran, name)
		l.mu.Unlock()
		if g := l.gates[name]; g != nil {
			g.wait()
		}
		l.mu.Lock()
		l.running--
		l.mu.Unlock()
		return nil
	})
}

func (l *noteLog) want(t *testing.T, names ...string) {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	if !slices.Equal(l.ran, names) {
		t.Fatalf("ran %q, want %q", l.ran, names)
	}
}

func TestTimersOfOneInstanceKeepTheirOrder(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		clock := faultschedule.NewClock(timerTestStart)
		open := func(t *testing.T) *Client { return openTimerTest(t, timerConfig(store), clock) }
		at := func(n int) time.Time { return timerTestStart.Add(time.Duration(n-100) * time.Second) }
		// Commands take turns on SQLite, so what fires beside one here is not
		// a command: a durable retry.
		react := &ReactorDef{Name: "react", Events: []string{"LeaseNoted"}, Retry: &RetryPolicy{Max: 3, Min: time.Second, MaxBackoff: time.Second}}
		retry := func(t *testing.T, c *Client, seq int64, id uuid.UUID, due time.Time) string {
			evt := &Event{Service: "Lease", Namespace: "ns", AggregateType: "Lease", AggregateID: id, GlobalSeq: seq,
				Version: 1, Type: "LeaseNoted", SchemaVersion: 1, Data: &intentEvent{}}
			if err := c.exhausted(t.Context(), "process:react", react, evt, errors.New("scripted"), 3); err != nil {
				t.Fatal(err)
			}
			execResource(t, c, `UPDATE loom_timers SET fire_at=$2 WHERE key=$1`, retryKey("react", evt), due)
			return retryKey("react", evt)
		}

		t.Run("commands", func(t *testing.T) {
			c := open(t)
			log := &noteLog{}
			note := log.note(t, "1", "2")
			// Written out of order, and by keys that sort otherwise.
			timerSchedule(t, c, note("3"), at(3), "a")
			timerSchedule(t, c, note("1"), at(1), "c")
			timerSchedule(t, c, note("2"), at(2), "b")
			other := &noteLog{}
			timerSchedule(t, c, other.note(t)("other"), at(4), "other")
			r := timersOf(t, c, 4)
			r.step()
			if store.Postgres() {
				r.fires("c", "other")
				r.ends()
				other.want(t, "other")
			}
			r.fires("c")
			log.gates["1"].reached(t, "the first")
			for range 3 { // however often it polls
				r.step()
				r.fires("c")
			}
			if got := r.dueAt("b"); !got.Equal(at(2)) {
				t.Fatalf("the second was claimed while it waited: due at %s", got)
			}

			// Nor does another instance start what waits for this one, on a
			// store that it shares.
			second := timersOf(t, open(t), 4)
			second.step()
			if store.Postgres() {
				second.fires()
			} else {
				for len(second.firing) > 0 { // only the other instance's command
					second.ends()
				}
				other.want(t, "other")
			}
			log.want(t, "1")

			log.gates["1"].release()
			r.ends()
			if !store.Postgres() { // it was the other instance's turn, whose row is gone
				r.fires("other")
				r.ends()
			}
			r.fires("b")                            // at once, without a poll
			log.gates["2"].reached(t, "the second") // so it is claimed by now
			second.step()
			second.fires()
			log.gates["2"].release()
			for len(r.firing) > 0 {
				r.ends()
			}
			log.want(t, "1", "2", "3")
			other.want(t, "other")
		})

		t.Run("what waits can be canceled or moved", func(t *testing.T) {
			c := open(t)
			log := &noteLog{}
			note := log.note(t, "1")
			for i, key := range []string{"first", "canceled", "moved", "last"} {
				timerSchedule(t, c, note(fmt.Sprint(i+1)), at(i), key)
			}
			r := timersOf(t, c, 4)
			r.step()
			r.fires("first")
			log.gates["1"].reached(t, "the first")
			if err := c.Dispatch(t.Context(), WithKey(CancelTimer(note("")), "canceled")); err != nil {
				t.Fatal(err)
			}
			later := clock.Now().Add(time.Hour)
			timerSchedule(t, c, note("moved"), later, "moved")
			log.gates["1"].release()
			for len(r.firing) > 0 {
				r.ends()
			}
			r.step() // a row that had changed ends its lane's turn until now
			for len(r.firing) > 0 {
				r.ends()
			}
			log.want(t, "1", "4")
			if got := r.dueAt("moved"); !got.Equal(later) {
				t.Fatalf("moved to %s, want %s", got, later)
			}
			execResource(t, c, `DELETE FROM loom_timers`)
		})

		t.Run("a key never overlaps itself", func(t *testing.T) {
			c := open(t)
			log, elsewhere := &noteLog{}, &noteLog{}
			note, other := log.note(t, "1"), elsewhere.note(t)
			timerSchedule(t, c, note("1"), at(1), "key")
			r := timersOf(t, c, 4)
			r.step()
			log.gates["1"].reached(t, "the first")
			// Armed again while it fires, for another instance, and due.
			timerSchedule(t, c, other("again"), at(2), "key")
			r.step()
			r.fires("key")
			elsewhere.want(t)
			log.gates["1"].release()
			r.ends()
			// The fire's delete left the new row alone, and it is next.
			r.step()
			for len(r.firing) > 0 {
				r.ends()
			}
			log.want(t, "1")
			elsewhere.want(t, "again")
			if n := countResource(t, c, `SELECT count(*) FROM loom_timers`); n != 0 {
				t.Fatalf("%d rows left", n)
			}

			// Its lease running out does not start it a second time either.
			again := &noteLog{}
			timerSchedule(t, c, again.note(t, "long")("long"), at(1), "long")
			r.step()
			again.gates["long"].reached(t, "the long one")
			clock.Jump(2 * timerLease)
			r.step()
			r.fires("long")
			again.gates["long"].release()
			r.ends()
			r.step()
			r.fires()
			again.want(t, "long")
		})

		t.Run("durable retries", func(t *testing.T) {
			c := open(t)
			c.reg.Processes = []*ReactorDef{react}
			defer func() { c.reg.Processes = nil }()
			g := newCloseGate(t)
			one, two := uuid.New(), uuid.New()
			var mu sync.Mutex
			var order []int64
			react.React = func(_ context.Context, evt *Event) ([]Command, error) {
				mu.Lock()
				order = append(order, evt.GlobalSeq)
				mu.Unlock()
				if evt.GlobalSeq == 1 {
					g.wait()
				}
				return nil, nil
			}
			third := retry(t, c, 3, two, at(3))
			retry(t, c, 2, one, at(2))
			first := retry(t, c, 1, one, at(1))
			r := timersOf(t, c, 4)
			r.step()
			r.fires(first, third)
			if f := r.ends(); f.row.key != third {
				t.Fatalf("%s ended", f.row.key)
			}
			r.fires(first)
			g.release()
			r.ends()
			r.ends()
			r.fires()
			if !slices.Equal(order, []int64{1, 3, 2}) && !slices.Equal(order, []int64{3, 1, 2}) {
				t.Fatalf("reacted to %v", order)
			}
		})

		t.Run("behind a long backlog of one instance", func(t *testing.T) {
			c := open(t)
			log, other := &noteLog{}, make(chan struct{})
			note := log.note(t, "0")
			const n = timerPage + timerLaneRows // more than is read or remembered at once
			timerSchedule(t, c, note("0"), at(0), "0")
			var insert string
			if store.Postgres() {
				insert = `SELECT x FROM generate_series(1, $2::int) x`
			} else {
				insert = `WITH RECURSIVE s(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM s WHERE x < $2) SELECT x FROM s`
			}
			execResource(t, c, `INSERT INTO loom_timers (service, namespace, key, command_type, command, meta, fire_at)
				SELECT service, namespace, 'n' || x, command_type, command, meta, $1 FROM loom_timers, (`+insert+`) AS s`, at(1), n)
			if err := c.Every("far behind", time.Hour, func(context.Context) error { close(other); return nil }); err != nil {
				t.Fatal(err)
			}
			if err := c.ensureSchedules(t.Context()); err != nil {
				t.Fatal(err)
			}
			r := timersOf(t, c, 4)
			r.step()
			select {
			case <-other:
			case <-time.After(30 * time.Second):
				t.Fatal("what is behind the backlog was not reached")
			}
			r.ends()
			for _, b := range r.backlogs {
				for lane, q := range b.lanes {
					if len(q.rows) > timerLaneRows {
						t.Fatalf("remembers %d rows of %s", len(q.rows), lane)
					}
				}
			}
			execResource(t, c, `DELETE FROM loom_timers`)
			log.gates["0"].release()
		})
	})
}

// TestTimerConcurrencyIsBounded counts the timers that fire at once, and the
// connections they can take. What holds connections runs in real time: a pool
// makes its callers wait in real time.
func TestTimerConcurrencyIsBounded(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		t.Run("the limit", func(t *testing.T) {
			const limit, timers = 3, 10
			clock := faultschedule.NewClock(timerTestStart)
			cfg := timerConfig(store)
			cfg.TimerConcurrency = limit
			c := openTimerTest(t, cfg, clock)
			g := newCloseGate(t)
			var running, most, ended atomic.Int64
			for i := range timers {
				if err := c.Every(fmt.Sprint("timer ", i), time.Hour, func(ctx context.Context) error {
					n := running.Add(1)
					for m := most.Load(); n > m && !most.CompareAndSwap(m, n); m = most.Load() {
					}
					timerBlock(ctx, clock, g)
					running.Add(-1)
					ended.Add(1)
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			}
			startTimerTest(t, c)
			t.Cleanup(g.release)
			eventually(t, "every slot to be taken", func() bool { return running.Load() == limit })
			timerAdvance(t, clock, 3*timerTestPoll)
			// Only what fires is claimed.
			if n := countResource(t, c, `SELECT count(*) FROM loom_timers WHERE fire_at > $1`, timerTestStart); n != limit {
				t.Fatalf("%d rows are claimed, want %d", n, limit)
			}
			g.release()
			eventually(t, "all of them", func() bool { return ended.Load() == timers })
			if n := most.Load(); n != limit {
				t.Fatalf("%d fired at once, want %d", n, limit)
			}
		})

		t.Run("the setting", func(t *testing.T) {
			cfg := timerConfig(store)
			cfg.TimerConcurrency = -1
			if _, err := New(cfg); err == nil {
				t.Fatal("a negative limit was accepted")
			}
			if !store.Postgres() {
				for asked, want := range map[int]int{0: 1, 1: 1, 40: 40} {
					cfg.TimerConcurrency = asked
					if got, err := openResourceTest(t, cfg).planPool(t.Context(), true); err != nil || got.timers != want {
						t.Errorf("asked for %d: %+v, %v", asked, got, err)
					}
				}
				return
			}
			for _, is := range []struct {
				conns         int32
				asked         int
				leads, runner bool
				want, least   int // want is 0 for a pool that is refused
			}{
				{conns: 2, least: 3},
				{conns: 3, want: 1},
				{conns: 4, want: 1},
				{conns: 5, want: 1},
				{conns: 6, want: 1},
				{conns: 50, want: 1},
				{conns: 6, asked: 8, want: 2}, // each could hold two
				{conns: 3, leads: true, least: 4},
				{conns: 4, leads: true, want: 1},
				{conns: 4, leads: true, runner: true, least: 5},
				{conns: 5, leads: true, runner: true, want: 1},
				{conns: 10, asked: 8, leads: true, want: 3},
				{conns: 50, asked: 8, leads: true, want: 8},
				{conns: 17, asked: 8, want: 7}, // lowered to what fits
				{conns: 18, asked: 8, want: 8},
				{conns: 63, asked: 30, leads: true, want: 30},
			} {
				var out strings.Builder
				cfg.DB, cfg.TimerConcurrency = timerPool(t, store, is.conns), is.asked
				cfg.Logger = slog.New(slog.NewTextHandler(&out, nil))
				c := openResourceTest(t, cfg)
				c.resourceRunner = is.runner
				if err := c.Every("function", time.Hour, func(context.Context) error { return nil }); err != nil {
					t.Fatal(err)
				}
				plan, err := c.planPool(t.Context(), is.leads)
				got := plan.timers
				if got != is.want || (err == nil) != (is.least == 0) ||
					err != nil && !strings.Contains(err.Error(), fmt.Sprintf("set it to at least %d", is.least)) {
					t.Errorf("%+v: %d, %v", is, got, err)
				}
				if warned := strings.Contains(out.String(), "one timer at a time"); warned != (is.want == 1) {
					t.Errorf("%+v: warned %t", is, warned)
				}
			}
		})

		if !store.Postgres() {
			return // a function has no way to the connections that Loom opens
		}
		// Each function keeps a connection for as long as it runs, and waits
		// for a second one while all of them do.
		hold := func(t *testing.T, c *Client, timers int, within time.Duration) (ended func() int) {
			var holding, tried sync.WaitGroup
			holding.Add(timers)
			tried.Add(timers)
			var n atomic.Int64
			for i := range timers {
				if err := c.Every(fmt.Sprint("holds ", i), time.Hour, func(ctx context.Context) error {
					ctx, cancel := context.WithTimeout(ctx, within)
					defer cancel()
					tx, err := c.pool.Begin(ctx)
					if err != nil {
						return err
					}
					defer tx.Rollback(context.Background())
					holding.Done()
					holding.Wait()
					err = c.Dispatch(ctx, noteLease())
					tried.Done()
					if err != nil {
						tried.Wait() // giving up must not let another one through
						return err
					}
					n.Add(1)
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			}
			return func() int { return int(n.Load()) }
		}
		client := func(t *testing.T, conns int32, timers int) *Client {
			own := store.Another(t)
			cfg := timerConfig(own)
			cfg.DB, cfg.TimerConcurrency = timerPool(t, own, conns), timers
			cfg.OnDeadLetter = func(context.Context, DeadLetter) {} // stands for the process lease
			c, err := New(cfg)
			if err == nil {
				err = c.Migrate(t.Context())
			}
			if err != nil {
				t.Fatal(err)
			}
			return c
		}
		// LISTEN, the lease, and one to work with. Each may hold two, unless it is alone.
		for timers, least := range map[int]int32{1: 4, 4: 11} {
			t.Run(fmt.Sprintf("the smallest pool for %d", timers), func(t *testing.T) {
				if timers == 1 {
					if err := client(t, least-1, timers).Start(t.Context(), closePoll); err == nil || !strings.Contains(err.Error(), fmt.Sprintf("at least %d", least)) {
						t.Fatalf("a smaller one: %v", err)
					}
				} else if plan, err := client(t, least-1, timers).planPool(t.Context(), true); err != nil || plan.timers != timers-1 {
					t.Fatalf("a smaller one: %+v, %v", plan, err)
				}
				c := client(t, least, timers)
				ended := hold(t, c, timers, 30*time.Second)
				startCloseTest(t, c)
				defer func() {
					if err := c.Close(context.Background()); err != nil {
						t.Error(err)
					}
				}()
				eventually(t, "every function to get its second connection", func() bool { return ended() == timers })
				eventually(t, "the lease", c.Leading)
				eventually(t, "the listener", func() bool {
					return countResource(t, c, `SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND query LIKE 'LISTEN %'`) == 1
				})
			})
		}
		// Why it is not smaller: without the one to work with, they wait for
		// each other. A deadline of their own is all that ends it.
		t.Run("one less", func(t *testing.T) {
			const timers = 3
			c := client(t, timers, timers) // nothing else runs in it
			c.log = slog.New(slog.NewTextHandler(io.Discard, nil))
			ended := hold(t, c, timers, time.Second)
			if err := c.ensureSchedules(t.Context()); err != nil {
				t.Fatal(err)
			}
			if n, err := c.fireDueTimers(t.Context(), timers); err != nil || n != timers {
				t.Fatalf("%d, %v", n, err)
			}
			if n := ended(); n != 0 {
				t.Fatalf("%d got a second connection", n)
			}
		})
	})
}

// With nothing set one timer fires at a time, as in v0.223.0, however large the pool is and on SQLite too:
// functions that share memory need no guard, and one never waits for another that runs beside it. The reactions of processes run
// beside it, and here neither ends before the other has begun.
func TestOneTimerFiresAtATimeByDefault(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, processes := range []int{0, 3} {
			t.Run(fmt.Sprintf("%d processes", processes), func(t *testing.T) {
				const each = 4 // of functions, commands and, beside processes, of durable retries
				own := store.Another(t)
				var running, together, began, ended, reacting atomic.Int64
				until := func(ctx context.Context, n *atomic.Int64) error {
					for n.Load() == 0 {
						if err := pollClose(ctx, "the other"); err != nil {
							return err
						}
					}
					return nil
				}
				fires := func(ctx context.Context) error {
					if running.Add(1) > 1 {
						together.Add(1)
					}
					defer running.Add(-1)
					began.Add(1)
					if processes > 0 {
						if err := until(ctx, &reacting); err != nil {
							return err
						}
					}
					for range 3 { // so that another one would begin meanwhile
						if err := pollClose(ctx, "the timer"); err != nil {
							return err
						}
					}
					ended.Add(1)
					return nil
				}
				note := func() Command { return timerNoteTo(t, func(string) error { return fires(t.Context()) })("") }
				retried := map[uuid.UUID]bool{}
				cfg := timerConfig(own)
				cfg.DB = timerPool(t, own, 40)
				scheduled := note()
				cfg.Registry.Schedules = []*ScheduleDef{{Name: "scheduled", Every: time.Hour, New: func() Command { return scheduled }}}
				want := int64(2*each + 1)
				for i := range processes {
					cfg.Registry.Processes = append(cfg.Registry.Processes, &ReactorDef{Name: fmt.Sprint("reacts", i), Events: []string{"LeaseNoted"}, From: FromOrigin,
						Retry: &RetryPolicy{Max: 3, Min: time.Millisecond, MaxBackoff: time.Millisecond},
						React: func(ctx context.Context, evt *Event) ([]Command, error) {
							if retried[evt.AggregateID] {
								return nil, fires(ctx)
							}
							reacting.Add(1)
							return nil, until(ctx, &began)
						}})
				}
				c := openCloseTest(t, cfg)
				for i := range each {
					if err := errors.Join(c.Every(fmt.Sprint("function ", i), time.Hour, fires), c.Schedule(t.Context(), At(note(), nowUTC().Add(-time.Hour)))); err != nil {
						t.Fatal(err)
					}
					if processes > 0 {
						evt := &Event{Service: "Lease", Namespace: "ns", AggregateType: "Lease", AggregateID: uuid.New(), GlobalSeq: int64(1000 + i),
							Version: 1, Type: "LeaseNoted", SchemaVersion: 1, Data: &intentEvent{}}
						retried[evt.AggregateID] = true
						if err := c.exhausted(t.Context(), "process:reacts0", cfg.Registry.Processes[0], evt, errors.New("scripted"), 3); err != nil {
							t.Fatal(err)
						}
						want++
					}
				}
				var begin sync.Once
				poolRun(t, c, func() bool {
					begin.Do(func() {
						if err := c.Dispatch(context.Background(), noteLease()); err != nil {
							t.Error(err)
						}
					})
					return ended.Load() >= want
				})
				if n := together.Load(); n != 0 || ended.Load() != want {
					t.Errorf("%d of %d timers began beside another one, want none of %d", n, ended.Load(), want)
				}
			})
		}
	})
}

// Start says once that a slow timer delays the rest, and how to change that, if there is anything to fire and nothing is set.
func TestStartSaysThatOneTimerFiresAtATime(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		function := func(c *Client) error {
			return c.Every("function", time.Hour, func(context.Context) error { return nil })
		}
		for _, is := range []struct {
			name  string
			asked int
			conns int32
			with  func(*Client) error
			says  bool
		}{
			{"nothing", 0, 40, func(*Client) error { return nil }, false},
			{"a function", 0, 40, function, true},
			{"a function on a small pool", 0, 3, function, true},
			{"a timer in the store", 0, 40, func(c *Client) error { return c.Schedule(t.Context(), After(noteLease(), time.Hour)) }, true},
			{"a transfer that may time out", 0, 40, func(c *Client) error {
				c.reg.Ledgers = []*LedgerDef{{Name: "L", Transfers: []LedgerTransferDef{{Name: "Pay"}, {Name: "Lend", Timeout: time.Hour}}}}
				return nil
			}, true},
			{"transfers that wait for ever", 0, 40, func(c *Client) error {
				c.reg.Ledgers = []*LedgerDef{{Name: "L", Transfers: []LedgerTransferDef{{Name: "Pay"}}}}
				return nil
			}, false},
			{"a setting of 1", 1, 40, function, false},
			{"a setting of 2", 2, 40, function, false},
		} {
			var out strings.Builder
			own := store.Another(t)
			cfg := timerConfig(own)
			cfg.DB, cfg.TimerConcurrency, cfg.Logger = timerPool(t, own, is.conns), is.asked, slog.New(slog.NewTextHandler(&out, nil))
			c := openCloseTest(t, cfg)
			if err := is.with(c); err != nil {
				t.Fatal(err)
			}
			out.Reset()
			if _, err := c.planPool(t.Context(), false); err != nil {
				t.Fatal(err)
			}
			said := strings.Count(out.String(), "a slow one delays the rest: set Config.TimerConcurrency above 1")
			if said != map[bool]int{true: 1}[is.says] || strings.Count(out.String(), "\n") != said {
				t.Errorf("%s: logged %q", is.name, out.String())
			}
		}
	})
}
