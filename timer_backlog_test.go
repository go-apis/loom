package loom

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/faultschedule"
	"github.com/google/uuid"
)

// timerReads counts the pages of due rows that a client reads, and their rows.
// With allow a page waits until it says that there may be so many.
type timerReads struct {
	Storage
	mu          sync.Mutex
	pages, rows int
	allow       func(ctx context.Context, pages int)
}

type countedTimerRows struct {
	Rows
	reads *timerReads
}

func (r countedTimerRows) Next() bool {
	ok := r.Rows.Next()
	if ok {
		r.reads.mu.Lock()
		r.reads.rows++
		r.reads.mu.Unlock()
	}
	return ok
}

func (s *timerReads) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	if !strings.Contains(sql, "FROM loom_timers WHERE service = $1 AND fire_at <= ") {
		return s.Storage.Query(ctx, sql, args...)
	}
	s.mu.Lock()
	s.pages++
	pages := s.pages
	s.mu.Unlock()
	if s.allow != nil {
		s.allow(ctx, pages)
	}
	rows, err := s.Storage.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	return countedTimerRows{rows, s}, nil
}

func (s *timerReads) counted() (pages, rows int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pages, s.rows
}

// timerBacklogInstance is the nth instance of timerBacklogOf.
func timerBacklogInstance(n int) uuid.UUID {
	return uuid.MustParse(fmt.Sprintf("00000000-0000-4000-8000-%012x", n))
}

// timerBacklogOf has commands to so many instances due, in turn, a
// millisecond apart from first on. Each is named by its place in the due order,
// from 1 on.
func timerBacklogOf(t testing.TB, c *Client, timers, instances int, first time.Time) {
	t.Helper()
	cmd := &timerNote{CommandBase: CommandBase{Namespace: "ns", AggregateID: timerBacklogInstance(0)}, Name: "0"}
	if err := c.Schedule(t.Context(), WithKey(At(cmd, first), "0")); err != nil {
		t.Fatal(err)
	}
	insert := `SELECT service, namespace, 'n' || x, command_type,
			command || jsonb_build_object('Name', x::text, 'aggregate_id', '00000000-0000-4000-8000-' || lpad(to_hex(x % $2::int), 12, '0')),
			meta, fire_at + x * interval '1 millisecond'
		FROM loom_timers, generate_series(1, $1::int) x WHERE key='0'`
	if c.pool == nil {
		insert = `WITH RECURSIVE s(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM s WHERE x < $1) SELECT service, namespace, 'n' || x, command_type,
			CAST(json_set(command, '$.Name', CAST(x AS TEXT), '$.aggregate_id', printf('00000000-0000-4000-8000-%012x', x % $2)) AS BLOB), -- as it is stored
			meta, fire_at + x * 1000
		FROM loom_timers, s WHERE key='0'`
	}
	for _, sql := range []string{`INSERT INTO loom_timers (service, namespace, key, command_type, command, meta, fire_at) ` + insert, `DELETE FROM loom_timers WHERE key='0'`} {
		args := []any{timers, instances}
		if strings.HasPrefix(sql, "DELETE") {
			args = nil
		}
		if _, err := c.db.Exec(t.Context(), sql, args...); err != nil {
			t.Fatal(err)
		}
	}
}

// TestTimerBacklogKeepsFiring has far more timers due than are read at a time,
// and counts the pages that are read for each one that fires. No page after the
// first ones is let through before another timer has fired, so a runner that
// needs more of them to go on stops here for good, whatever the machine. What a
// poll reads is counted by TestTimerPollsReadNoBacklogAgain.
//
// It runs in real time: nothing in it waits for the clock.
func TestTimerBacklogKeepsFiring(t *testing.T) {
	const timers, enough, ahead = 10_000, 60, 3
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, is := range []struct {
			name      string
			instances int
		}{{"one instance", 1}, {"three instances", 3}, {"many instances", timers}} {
			t.Run(is.name, func(t *testing.T) {
				var mu sync.Mutex
				changed := make(chan struct{})
				fired, behind := 0, 0 // behind: how many had when the last one did
				last := map[uuid.UUID]int{}
				cfg := timerConfig(store.Another(t))
				cfg.TimerConcurrency = 4
				notes := cfg.Registry.Aggregates[0].Commands
				notes[len(notes)-1].Handle = func(_ context.Context, _ AggregateState, cmd Command) ([]any, error) {
					note := cmd.(*timerNote)
					n, err := strconv.Atoi(note.Name)
					mu.Lock()
					defer mu.Unlock()
					if err != nil || n <= last[note.AggregateID] {
						t.Errorf("%q to %s after %d: %v", note.Name, note.AggregateID, last[note.AggregateID], err)
					}
					last[note.AggregateID] = n
					if fired++; note.AggregateID == timerBacklogInstance(timers) {
						behind = fired
					}
					close(changed)
					changed = make(chan struct{})
					return []any{&intentEvent{}}, nil
				}
				// until waits for the fires to get somewhere, or for ctx.
				until := func(ctx context.Context, there func() bool) bool {
					for {
						mu.Lock()
						ok, next := there(), changed
						mu.Unlock()
						if ok {
							return true
						}
						select {
						case <-next:
						case <-ctx.Done():
							return false
						}
					}
				}

				c := openCloseTest(t, cfg)
				// The last one is to an instance of its own.
				timerBacklogOf(t, c, timers-1, is.instances, nowUTC().Add(-time.Hour))
				if err := c.Schedule(t.Context(), WithKey(At(&timerNote{CommandBase: CommandBase{Namespace: "ns", AggregateID: timerBacklogInstance(timers)}, Name: strconv.Itoa(timers)},
					nowUTC().Add(-time.Minute)), "last")); err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
				defer cancel()
				reads := &timerReads{Storage: c.db, allow: func(ctx context.Context, pages int) {
					until(ctx, func() bool { return pages <= fired+ahead })
				}}
				c.db = reads
				if err := c.Start(context.Background(), time.Hour); err != nil {
					t.Fatal(err)
				}
				defer func() {
					if err := c.Close(context.Background()); err != nil {
						t.Error(err)
					}
				}()

				there := until(ctx, func() bool { return fired >= enough })
				pages, rows := reads.counted()
				mu.Lock()
				t.Logf("%d pages with %d rows for %d timers", pages, rows, fired)
				mu.Unlock()
				if !there {
					t.Fatalf("no more fire until another page is read")
				}
				if is.instances == timers {
					return // it is the last one's turn after all others
				}
				if !until(ctx, func() bool { return behind > 0 }) {
					t.Fatal("the instance behind the backlog did not get its turn")
				}
				mu.Lock()
				t.Logf("the instance behind the backlog had its turn after %d others", behind)
				if behind > timers/10 {
					t.Errorf("the instance behind the backlog had its turn after %d others", behind)
				}
				mu.Unlock()
			})
		}
	})
}

// failsOnce fails the first statement that goes on from one timer to the next, as a
// lost connection does, and if both is set the one after it, which deletes the first.
type failsOnce struct {
	dbConn
	both bool

	mu           sync.Mutex // the notifier has a goroutine of its own
	failed, kept bool
}

type failedRow struct{}

func (failedRow) Scan(...any) error { return errors.New("scripted") }

func (s *failsOnce) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	s.mu.Lock()
	fails := handsOver(ctx) && !s.failed
	s.failed = s.failed || fails
	s.mu.Unlock()
	if fails {
		return failedRow{}
	}
	return s.dbConn.QueryRow(ctx, sql, args...)
}

func (s *failsOnce) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	s.mu.Lock()
	fails := s.both && s.failed && !s.kept && strings.HasPrefix(strings.TrimSpace(sql), "DELETE FROM loom_timers")
	s.kept = s.kept || fails
	s.mu.Unlock()
	if fails {
		return nil, errors.New("scripted")
	}
	return s.dbConn.Exec(ctx, sql, args...)
}

// A fire on PostgreSQL deletes its row and claims the next one of its instance in one
// transaction. If that fails its row is deleted alone, and it does not fire again. If
// that fails too both are due, and the first one goes first.
func TestATimerThatCannotGoOnKeepsTheOrder(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if !store.Postgres() {
			return // each row is claimed alone there
		}
		for _, both := range []bool{false, true} {
			var ran []string
			cfg := timerConfig(store.Another(t))
			notes := cfg.Registry.Aggregates[0].Commands
			notes[len(notes)-1].Handle = func(_ context.Context, _ AggregateState, cmd Command) ([]any, error) {
				ran = append(ran, cmd.(*timerNote).Name) // one at a time
				return []any{&intentEvent{}}, nil
			}
			c := openTimerTest(t, cfg, faultschedule.NewClock(timerTestStart))
			timerBacklogOf(t, c, 5, 1, timerTestStart.Add(-time.Hour))
			onClock := c.db.(*workflowTestStorage)
			fails := &failsOnce{dbConn: onClock.db, both: both}
			onClock.db = fails
			r := timersOf(t, c, 4)
			for countResource(t, c, `SELECT count(*) FROM loom_timers`) > 0 {
				r.step()
				for len(r.firing) > 0 {
					f := <-r.done
					r.finished(f)
					if (f.err != nil) != (f.before != nil) {
						t.Fatal(f.err)
					}
					r.refill()
				}
			}
			want := []string{"1", "2", "3", "4", "5"}
			if both {
				want = slices.Insert(want, 0, "1")
			}
			fails.mu.Lock()
			failed, kept := fails.failed, fails.kept
			fails.mu.Unlock()
			if !failed || kept != both || !slices.Equal(ran, want) {
				t.Errorf("its row stays %t: ran %q, want %q", both, ran, want)
			}
		}
	})
}

// With every slot taken and more instances than slots, each of which has a
// backlog, the instances still take turns: a fire goes on with its own only if
// no other waits for the slot (handOver), and a free slot goes to the instance
// whose last start is the longest ago. So none whose fire has just ended starts
// again while another was already waiting. And as the test has the fires end in the
// order in which they began, on PostgreSQL, none runs far more often than another.
//
// There is one exception, once a fire is slow. A and B fire, and C waits:
//
//	B ends, C starts    B waits
//	C ends, B starts    C waits
//	A ends, A starts    C still waits, but has had a turn since A's last
//
// That is allowed only there, and only from a slot that is free: a fire never
// goes on with its own meanwhile.
func TestTimerBacklogsTakeTurnsForTheSlots(t *testing.T) {
	const timers, instances, slots = 90, 3, 2
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, slow := range []bool{false, true} {
			if slow && !store.Postgres() {
				continue // commands run one at a time there
			}
			var mu sync.Mutex
			ran := map[uuid.UUID]int{}
			gates := map[string]chan struct{}{} // by key: what a command waits for, on PostgreSQL
			gate := func(key string) chan struct{} {
				mu.Lock()
				defer mu.Unlock()
				if gates[key] == nil {
					gates[key] = make(chan struct{})
				}
				return gates[key]
			}
			cfg := timerConfig(store)
			notes := cfg.Registry.Aggregates[0].Commands
			notes[len(notes)-1].Handle = func(ctx context.Context, _ AggregateState, cmd Command) ([]any, error) {
				mu.Lock()
				ran[cmd.(*timerNote).AggregateID]++
				least, most := timers, 0
				for n := range instances {
					least, most = min(least, ran[timerBacklogInstance(n)]), max(most, ran[timerBacklogInstance(n)])
				}
				mu.Unlock()
				if !slow && most-least > slots+1 {
					t.Errorf("one instance had %d turns and another %d", most, least)
				}
				if store.Postgres() {
					select {
					case <-gate("n" + cmd.(*timerNote).Name):
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				}
				return []any{&intentEvent{}}, nil
			}
			c := openTimerTest(t, cfg, faultschedule.NewClock(timerTestStart))
			timerBacklogOf(t, c, timers, instances, timerTestStart.Add(-time.Hour))
			r := timersOf(t, c, slots)

			var began []string          // the keys that have started, in that order
			var fired [instances]int    // how many each has started
			var last [instances]int     // when each last did: its place in began
			var waiting [instances]bool // after the free slots were last filled
			exceptions := 0
			// look compares what fires now with what did when it last looked.
			// Since then a fire went on with its own (goesOn), or free slots were
			// filled.
			look := func(goesOn bool) {
				t.Helper()
				number := func(key string) int {
					x, err := strconv.Atoi(strings.TrimPrefix(key, "n"))
					if err != nil {
						t.Fatal(err)
					}
					return x
				}
				var firing [instances]bool
				var starts []string
				for key := range r.firing {
					firing[number(key)%instances] = true
					if !slices.Contains(began, key) {
						starts = append(starts, key)
					}
				}
				slices.SortFunc(starts, func(a, b string) int { return number(a) - number(b) })
				for _, key := range starts {
					of := number(key) % instances
					for other := range instances {
						if !waiting[other] || firing[other] {
							continue
						}
						longer := last[of] < last[other] || fired[of] == 0 // since its last start
						switch {
						case waiting[of] && longer:
						case slow && !goesOn && longer:
							exceptions++
						case waiting[of]:
							t.Errorf("slow %t: instance %d started before %d, whose last start is longer ago; so far %v", slow, of, other, fired)
						default:
							t.Errorf("slow %t: instance %d started again while %d was waiting; so far %v", slow, of, other, fired)
						}
					}
					began = append(began, key)
					fired[of]++
					last[of] = len(began)
				}
				if goesOn {
					return // what has just ended is not waiting yet
				}
				for n := range instances {
					waiting[n] = !firing[n] && fired[n] < timers/instances
				}
			}
			// goOn lets one command end: that which began first. With slow it is the
			// one that began last, and the first only every fifth time.
			var open string
			ends := 0
			goOn := func() {
				if _, still := r.firing[open]; still || !store.Postgres() {
					return
				}
				order := slices.Clone(began)
				if ends++; slow && ends%5 != 0 {
					slices.Reverse(order)
				}
				for _, key := range order {
					if _, fires := r.firing[key]; fires {
						open = key
						close(gate(key))
						return
					}
				}
			}
			r.step()
			look(false)
			for len(r.firing) > 0 && !t.Failed() {
				goOn()
				var f timerFired
				select {
				case f = <-r.done:
				case <-time.After(30 * time.Second):
					t.Fatalf("slow %t: no fire ended; so far %v", slow, fired)
				}
				if f.err != nil {
					t.Fatal(f.err)
				}
				r.finished(f)
				look(true)
				r.refill()
				look(false)
			}
			if t.Failed() {
				return // the end of the test's context ends what still fires
			}
			if left := countResource(t, c, `SELECT count(*) FROM loom_timers`); left > 0 {
				t.Fatalf("%d timers did not fire", left)
			}
			if slow && exceptions == 0 {
				t.Error("the exception did not come up, so this does not show that it is one")
			}
			for n := range instances {
				if got := ran[timerBacklogInstance(n)]; got != timers/instances || fired[n] != got {
					t.Errorf("instance %d: %d commands ran and %d fires began, want %d", n, got, fired[n], timers/instances)
				}
			}
		}
	})
}

// A runner that stops reads no more of what its fires say, and Close waits for
// them. So none may have to wait for a reader, though each may speak twice: once
// its command has run, and at its end.
func TestTimerFiresEndWithoutTheRunner(t *testing.T) {
	const slots = 2
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if !store.Postgres() {
			return // each speaks once there
		}
		c := openTimerTest(t, timerConfig(store), faultschedule.NewClock(timerTestStart))
		timerBacklogOf(t, c, 10, slots, timerTestStart.Add(-time.Hour))
		r := timersOf(t, c, slots)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		if err := r.fillAll(ctx); err != nil {
			t.Fatal(err)
		}
		said := func(n int) {
			t.Helper()
			for deadline := time.Now().Add(10 * time.Second); len(r.done) < n; time.Sleep(time.Millisecond) {
				if time.Now().After(deadline) {
					t.Fatalf("the fires said %d things of %d", len(r.done), n)
				}
			}
		}
		said(slots)
		cancel()
		said(2 * slots)
	})
}

// A schedule's tick may be a command to an instance that has timers too. It is no timer
// that is over once it has run: its row stays, and is due again.
func TestAScheduleTicksOnAmongTimers(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		var ran []string
		cfg := timerConfig(store)
		notes := cfg.Registry.Aggregates[0].Commands
		notes[len(notes)-1].Handle = func(_ context.Context, _ AggregateState, cmd Command) ([]any, error) {
			ran = append(ran, cmd.(*timerNote).Name) // one at a time
			return []any{&intentEvent{}}, nil
		}
		cfg.Registry.Schedules = []*ScheduleDef{{Name: "tick", Command: "NoteTimer", Every: time.Hour, New: func() Command {
			return &timerNote{CommandBase: CommandBase{Namespace: "ns", AggregateID: timerBacklogInstance(0)}, Name: "tick"}
		}}}
		clock := faultschedule.NewClock(timerTestStart)
		c := openTimerTest(t, cfg, clock)
		timerBacklogOf(t, c, 4, 1, timerTestStart.Add(-2*time.Millisecond)) // the tick is due among them
		if err := c.ensureSchedules(t.Context()); err != nil {
			t.Fatal(err)
		}
		r := timersOf(t, c, 4)
		for range 3 {
			r.step()
			for len(r.firing) > 0 {
				r.ends()
			}
			timerAdvance(t, clock, time.Hour)
		}
		if left := countResource(t, c, `SELECT count(*) FROM loom_timers`); left != 1 {
			t.Errorf("%d rows are left, want the schedule's", left)
		}
		slices.Sort(ran)
		if want := []string{"1", "2", "3", "4", "tick", "tick", "tick"}; !slices.Equal(ran, want) {
			t.Errorf("ran %q, want %q", ran, want)
		}
	})
}

// A deadline is any time, also one before Go's zero time, and is met by a runner that has read all
// there was before it was written as well.
func TestADeadlineBeforeTheYearOneIsDue(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		c := openTimerTest(t, timerConfig(store.Own(t)), faultschedule.NewClock(timerTestStart))
		log := &noteLog{}
		note := log.note(t)
		timerSchedule(t, c, note("zero"), time.Time{}, "zero")
		timerSchedule(t, c, note("before"), time.Time{}.Add(-time.Second), "before")
		r := timersOf(t, c, 4)
		r.untilIdle()
		log.want(t, "before", "zero")
		timerSchedule(t, c, note("late"), time.Time{}.Add(-time.Hour), "late")
		r.untilIdle()
		log.want(t, "before", "zero", "late")
	})
}
