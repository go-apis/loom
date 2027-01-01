package loom

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/faultschedule"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

// A page that takes longer to read than the poll is followed by the next poll, which has
// the runner look again at what it has passed and at what others fire. Neither may
// keep it from going on to what it has not seen yet.
func TestTimersPastTheFirstPageFire(t *testing.T) {
	sizes := timerSizes{page: 50, laneRows: 50, few: 16} // a tenth of a service's pages, so of its time too
	page := sizes.page
	timers := 2*page + 1
	// Another instance fires the first timer of one more instance all the time, so that each
	// poll has that to ask about too.
	elsewhere := func(t *testing.T, store e2e.ResourceStore, clock *faultschedule.Clock, first time.Time) (release func()) {
		t.Helper()
		other := openTimerTest(t, timerConfig(store), clock)
		log := &noteLog{}
		note := log.note(t, "hangs")
		timerSchedule(t, other, note("hangs"), first.Add(-time.Second), "hangs")
		r := timersOf(t, other, 1)
		r.step()
		r.fires("hangs")
		log.gates["hangs"].reached(t, "the other instance's timer")
		timerSchedule(t, other, note("behind"), first.Add(-time.Second), "hangs too")
		return log.gates["hangs"].release
	}
	shapes := map[string]int{"one instance": 1, "many instances": timers}

	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for name, instances := range shapes {
			// Each read takes until after the next poll. The reads are counted.
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				store := store.Own(t)
				clock := faultschedule.NewClock(timerTestStart)
				first := timerTestStart.Add(-time.Hour)
				c := openTimerTest(t, timerConfig(store), clock)
				c.timerSizes = sizes
				release := elsewhere(t, store, clock, first)
				defer release()
				timerBacklogOf(t, c, timers, instances, first)
				r := timersOf(t, c, 4)
				left := func() int {
					return countResource(t, c, `SELECT count(*) FROM loom_timers WHERE key NOT LIKE 'hangs%'`)
				}
				most := timerReadsAtMost(page, len(r.backlogs), timers+1, 1)
				reads := 0
				for left() > 0 {
					if reads++; reads > most {
						t.Fatalf("%d of %d timers have not fired after %d reads", left(), timers, most)
					}
					r.poll()
					r.read(t.Context())
					if r.reading == nil {
						t.Fatalf("nothing is read with %d timers left", left())
					}
					if err := r.took(<-r.pages); err != nil {
						t.Fatal(err)
					}
					for r.startOne() || len(r.firing) > 0 {
						for r.startOne() {
						}
						f := <-r.done
						if f.err != nil {
							t.Fatal(f.err)
						}
						r.finished(f)
					}
				}
				t.Logf("%d reads for %d timers, %d at most", reads, timers, most)
			})
		}

		// Another instance takes a timer after each read, and has fired it before the next one, so that its lane is free
		// again. Whoever then tries to claim it finds it gone.
		for _, tc := range []struct{ slots, timers, instances int }{
			{1, 40, 1}, {4, 40, 1}, // fewer than a page
			{1, timers, 1}, {4, timers, 1}, {4, timers, 3}, {4, timers, timers},
		} {
			for _, takes := range []int{1, 2} { // each time, or each second time
				t.Run(fmt.Sprintf("%d slots, %d timers of %d instances, one is taken every %d reads", tc.slots, tc.timers, tc.instances, takes), func(t *testing.T) {
					t.Parallel()
					store := store.Own(t)
					clock := faultschedule.NewClock(timerTestStart)
					var mu sync.Mutex
					fired := map[string]int{}
					cfg := timerConfig(store)
					notes := cfg.Registry.Aggregates[0].Commands
					notes[len(notes)-1].New = func() Command {
						return &timerNote{validate: func(_ uuid.UUID, name string) error {
							mu.Lock()
							defer mu.Unlock()
							fired[name]++
							return nil
						}}
					}
					c, other := openTimerTest(t, cfg, clock), openTimerTest(t, cfg, clock)
					c.timerSizes = sizes
					timerBacklogOf(t, c, tc.timers, tc.instances, timerTestStart.Add(-time.Hour))
					r := timersOf(t, c, tc.slots)
					reads, taken, lost := 0, 0, 0
					for countResource(t, c, `SELECT count(*) FROM loom_timers`) > 0 {
						r.poll() // comes after each read
						r.read(t.Context())
						if r.reading == nil {
							t.Fatal("nothing is read, and timers are left")
						}
						if err := r.took(<-r.pages); err != nil {
							t.Fatal(err)
						}
						if reads++; reads%takes == 0 {
							for _, b := range r.backlogs {
								if i := b.next(); i >= 0 {
									row := b.turns[i].rows[0]
									if err := fireTimerBy(t, other, row); err != nil {
										t.Fatal(err)
									}
									taken++
								}
							}
						}
						// The runner's own claims are lost to those that the other one has taken, and to nothing else.
						if most := timerReadsAtMost(page, len(r.backlogs), tc.timers, tc.instances) + timerReadsForLosses(page, len(r.backlogs), tc.timers, taken); reads > most {
							t.Fatalf("timers are left after %d reads, of which %d were taken by the other instance: %d at most", reads, taken, most)
						}
						for r.startOne() || len(r.firing) > 0 {
							for r.startOne() {
							}
							f := <-r.done
							if f.err != nil {
								t.Fatal(f.err)
							}
							if f.lost {
								lost++
							}
							r.finished(f)
						}
					}
					for name, n := range fired {
						if n != 1 {
							t.Errorf("%s fired %d times", name, n)
						}
					}
					if len(fired) != tc.timers || lost != taken {
						t.Errorf("%d of %d timers fired, and %d of %d claims were lost", len(fired), tc.timers, lost, taken)
					}
					t.Logf("%d reads for %d timers, of which the other instance took %d", reads, tc.timers, taken)
				})
			}
		}

		// The same while commands run for longer than the bound has reads. A read counts if a timer
		// could have started instead: a slot is free, and nothing of its instance fires.
		for _, tc := range []struct {
			slots, timers, instances int
			hangs                    bool // the first command, until those of all other instances have ended, each at once
		}{
			{1, page + 1, 1, false},
			{1, page + 1, page + 1, false},
			{2, 2, 1, false}, // the free slot has nothing to start, and polls go on
			{2, page + 1, 1, false},
			{2, 2*page + 2, 2, false},
			{4, page + 1, 3, false},
			{4, page + 1, page + 1, false},
			{2, 4*page + 2, 2, true},
			{4, 6*page + 2, 3, true},
		} {
			if tc.hangs && !store.Postgres() {
				continue // it has one slot for commands
			}
			t.Run(fmt.Sprintf("%d slots, %d timers of %d instances, one hangs=%t", tc.slots, tc.timers, tc.instances, tc.hangs), func(t *testing.T) {
				t.Parallel()
				ends, over := make(chan struct{}), make(chan struct{})
				defer close(over) // a test that has failed waits for no command
				var mu sync.Mutex
				fired := map[string]int{}
				left := map[string]int{} // by lane: those that have not started
				cfg := timerConfig(store.Own(t))
				notes := cfg.Registry.Aggregates[0].Commands
				notes[len(notes)-1].New = func() Command {
					return &timerNote{validate: func(id uuid.UUID, name string) error {
						mu.Lock()
						fired[name]++
						mu.Unlock()
						if !tc.hangs || id == timerBacklogInstance(0) {
							select {
							case <-ends:
							case <-over:
							}
						}
						return nil
					}}
				}
				c := openTimerTest(t, cfg, faultschedule.NewClock(timerTestStart))
				c.timerSizes = sizes
				timerBacklogOf(t, c, tc.timers, tc.instances, timerTestStart.Add(-time.Hour))
				all, err := c.timerRows(t.Context(), "true")
				if err != nil || len(all) != tc.timers {
					t.Fatal(len(all), err)
				}
				for _, row := range all {
					left[row.lane]++
				}
				r := timersOf(t, c, tc.slots)
				begun := map[string]bool{}
				// could says whether one more could fire, if the runner knew all there is.
				could := func() bool {
					busy := map[string]bool{}
					for key, row := range r.firing {
						if busy[row.lane] = true; !begun[key] {
							begun[key] = true
							if left[row.lane]--; left[row.lane] == 0 {
								delete(left, row.lane)
							}
						}
					}
					for _, b := range r.backlogs { // that of the commands
						if b.has(true) && (b.running == b.slots || len(r.firing) == r.limit) {
							return false
						}
					}
					for lane := range left {
						if !busy[lane] {
							return true
						}
					}
					return false
				}
				most := timerReadsAtMost(page, len(r.backlogs), tc.timers, tc.instances)
				if tc.timers/tc.instances <= sizes.laneRows {
					most = timerReadsAtMost(page, len(r.backlogs), tc.timers, 0)
				}
				reads, waited := 0, 0
				for ended, idle := 0, true; ended < tc.timers; {
					if idle || ended%20 == 0 {
						r.poll()
					}
					r.fill(t.Context())
					waits := could()
					idle = r.reading == nil && len(r.firing) == 0
					if r.reading != nil {
						if reads++; waits {
							waited++
						}
						if err := r.took(<-r.pages); err != nil {
							t.Fatal(err)
						}
					}
					if waited > most {
						t.Fatalf("a timer that could start has waited for %d reads, and %d of %d have fired", waited, ended, tc.timers)
					}
					finish := func() {
						f := <-r.done
						if f.err != nil {
							t.Fatal(f.err)
						}
						r.finished(f)
						if _, still := r.firing[f.row.key]; !still {
							ended++
						}
						could() // sees the one that is handed over
					}
					if tc.hangs && ended < tc.timers-tc.timers/tc.instances {
						for {
							_, hangs := r.firing[fmt.Sprintf("n%d", tc.instances)] // the first of instance 0
							if len(r.firing) == 0 || hangs && len(r.firing) == 1 {
								break
							}
							finish()
						}
						r.poll() // comes after each read
						continue
					}
					if len(r.firing) == 0 || ended == 0 && reads <= 2*most {
						continue
					}
					ends <- struct{}{}
					for n := ended; ended == n; {
						finish()
					}
				}
				for name, n := range fired {
					if n != 1 {
						t.Errorf("%s fired %d times", name, n)
					}
				}
				if len(fired) != tc.timers || countResource(t, c, `SELECT count(*) FROM loom_timers`) > 0 {
					t.Errorf("%d of %d timers fired", len(fired), tc.timers)
				}
				t.Logf("%d reads for %d timers, of which one that could start waited for %d, %d at most", reads, tc.timers, waited, most)
			})
		}

		// The same in a started client, in real time.
		t.Run("started", func(t *testing.T) {
			t.Parallel()
			const poll = time.Millisecond
			timers := page + 50
			store := store.Own(t)
			var mu sync.Mutex
			fired := map[int]int{}
			all := make(chan struct{})
			cfg := timerConfig(store)
			cfg.TimerConcurrency = 4
			notes := cfg.Registry.Aggregates[0].Commands
			notes[len(notes)-1].Handle = func(_ context.Context, _ AggregateState, cmd Command) ([]any, error) {
				n, err := strconv.Atoi(cmd.(*timerNote).Name)
				mu.Lock()
				defer mu.Unlock()
				if fired[n]++; err != nil || fired[n] > 1 {
					t.Errorf("%d fired %d times: %v", n, fired[n], err)
				}
				if len(fired) == timers {
					close(all)
				}
				return []any{&intentEvent{}}, nil
			}
			c := openCloseTest(t, cfg)
			c.timerSizes = sizes
			timerBacklogOf(t, c, timers, 40, nowUTC().Add(-time.Hour))
			// real time: a page that takes longer to read than the poll is what this is about
			c.db = &timerReads{Storage: c.db, allow: func(context.Context, int) { time.Sleep(3 * poll) }}
			if err := c.Start(context.Background(), poll); err != nil {
				t.Fatal(err)
			}
			// However slow the machine is, one fires now and then.
			for before, done := -1, false; !done; {
				select {
				case <-all:
					done = true
				case <-time.After(20 * time.Second):
					mu.Lock()
					n := len(fired)
					mu.Unlock()
					if done = n == before; done {
						t.Errorf("%d of %d timers have fired", n, timers)
					}
					before = n
				}
			}
			if err := c.Close(context.Background()); err != nil {
				t.Fatal(err)
			}
		})
	})
}

// A timer that is written late, due behind more than a page of timers that cannot start, is found by the next sweep from the start. That
// one is paid for by polls and fires, and costs what was due when the last one came to its end, also if nearly all of that was cancelled
// since. The timer fires all the same. Other timers that come due and fire meanwhile do not put it off, nor do those that were armed again
// and again ahead of the last sweep, which has read them each time.
func TestALateTimerFiresAfterACancelledBacklog(t *testing.T) {
	const pages = 100
	small, own := timerSizes{page: 10, laneRows: 10, few: 16}, timerSizes{timerPage, timerLaneRows, timerLanesFew}
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, tc := range []struct {
			sizes   timerSizes
			waits   int  // timers of one lane, of which another instance fires the first
			backlog int  // the others, which are cancelled after a sweep has read them
			behind  bool // these are of that lane too
			others  int  // that come due and fire after each poll, one by one
			rearmed bool // before the others are cancelled: a page of them after each read
		}{
			{small, 3 * small.page, pages * small.page, false, 0, false},
			{small, 3 * small.page, pages * small.page, false, 5, false},
			{small, 3 * small.page, small.page + 1, false, 0, true},
			{own, 1001, 4001, true, 0, false},
		} {
			others, sizes, backlog := tc.others, tc.sizes, tc.backlog
			t.Run(fmt.Sprintf("%d wait, %d cancelled, %d others at each poll, armed again=%t", tc.waits-1, backlog, others, tc.rearmed), func(t *testing.T) {
				t.Parallel()
				store := store.Own(t)
				clock := faultschedule.NewClock(timerTestStart)
				c, other := openTimerTest(t, timerConfig(store), clock), openTimerTest(t, timerConfig(store), clock)
				c.timerSizes = sizes
				first := timerTestStart.Add(-time.Hour)

				// Another instance fires the first, so the others of its lane wait.
				if tc.behind {
					timerBacklogOf(t, c, tc.waits, 1, first.Add(-time.Minute))
					execResource(t, c, `UPDATE loom_timers SET key = 'waits ' || key`)
				} else {
					waits := timerNoteTo(t, func(string) error { return nil })
					for i := range tc.waits {
						name := fmt.Sprintf("waits n%d", i+1)
						timerSchedule(t, c, waits(name), first.Add(time.Duration(i-1000)*time.Millisecond), name)
					}
				}
				defer claimTimerBy(t, other, "waits n1")()
				timerBacklogOf(t, c, backlog, 1, first)
				r := timersOf(t, c, 4)
				read := func() {
					t.Helper()
					if r.read(t.Context()); r.reading != nil {
						if err := r.took(<-r.pages); err != nil {
							t.Fatal(err)
						}
					}
					for _, b := range r.backlogs { // what the next sweep costs
						if price := (backlog+tc.waits)/sizes.page + 1; b.ended && b.pages > price {
							t.Fatalf("the next sweep costs %d pages, and what was due fills %d", b.pages, price)
						}
					}
				}
				for _, b := range r.backlogs { // the one of the commands
					for n := 1; b.has(true) && !b.over; n++ {
						read()
						if tc.rearmed && n < 3*pages { // those that are due first go behind the others
							execResource(t, c, `UPDATE loom_timers SET fire_at=$1 WHERE key IN (SELECT key FROM loom_timers WHERE key LIKE 'n%' ORDER BY fire_at LIMIT $2)`,
								first.Add(time.Duration(n)*time.Second), sizes.page)
						}
					}
				}
				execResource(t, c, `DELETE FROM loom_timers WHERE key NOT LIKE 'waits%'`)

				var fired []string // one at a time
				notes := func(name string) error { fired = append(fired, name); return nil }
				late, note := timerNoteTo(t, notes), timerNoteTo(t, notes) // the claim of a timer finds one that goes before it
				timerSchedule(t, c, late("late"), first.Add(-time.Millisecond), "late")
				polls, most := 0, timerReadsForRestart(sizes.page, len(r.backlogs), backlog+tc.waits)
				for !slices.Contains(fired, "late") {
					if polls++; polls > most {
						t.Fatalf("it has not fired after %d polls with a read each", most)
					}
					r.poll() // comes after each read
					for i := range others + 1 {
						if i > 0 {
							name := fmt.Sprintf("other %d of poll %d", i, polls)
							timerSchedule(t, c, note(name), timerTestStart.Add(-time.Second+time.Duration(polls*others+i)*time.Millisecond), name)
						}
						read()
						for r.startOne() {
							f := <-r.done
							for ; f.next != nil; f = <-r.done {
								r.finished(f)
							}
							if f.err != nil {
								t.Fatal(f.err)
							}
							r.finished(f)
						}
					}
				}
				t.Logf("it fired after %d polls, %d at most", polls, most)
			})
		}
	})
}

// startOne starts the timer whose turn it is, if there is a slot for it.
func (r timersByHand) startOne() bool {
	r.t.Helper()
	if len(r.firing) >= r.limit {
		return false
	}
	row, ok := r.next()
	if ok {
		r.start(r.t.Context(), row)
	}
	return ok
}

// timerReadsAtMost is the bound that timer_backlog.go gives, whatever the poll and the slots: how many
// pages are read, until each of so many due timers has been claimed, while one of them could have
// started. So many instances have more of them than are remembered.
func timerReadsAtMost(page, backlogs, due, long int) int {
	pages := due/page + 1
	return backlogs * timerReadKinds * (1 + long) * (pages + 1)
}

// timerReadsForRestart is the bound that timer_backlog.go gives for a timer that has to wait for the next sweep, if so many were due at
// once: how many pages are read before it can start, with a poll after each.
func timerReadsForRestart(page, backlogs, due int) int {
	return 3 * (due/page + 2) * backlogs * timerReadKinds
}

// timerReadsForLosses is what that bound adds if so many were claimed by others in between.
func timerReadsForLosses(page, backlogs, due, lost int) int {
	return backlogs * timerReadKinds * lost * (due/page + 3)
}

// fireTimerBy has another instance fire a timer from its claim to its record.
func fireTimerBy(t *testing.T, c *Client, row timerRow) error {
	t.Helper()
	hold, err := c.holdTimer(t.Context(), row)
	if err != nil {
		return err
	}
	defer hold.end(true)
	d, ok, err := c.claimTimer(t.Context(), row, hold, nil)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("%s was not claimed", row.key)
	}
	return c.fireClaimed(t.Context(), d)
}

// midRead is a store in which something happens once while a page of due timers is read, before
// it is asked what others fire.
type midRead struct {
	Storage
	then func()
}

func (s *midRead) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	if then := s.then; then != nil && strings.Contains(sql, "FROM loom_timers WHERE service = $1 AND fire_at > now()") {
		s.then = nil
		then()
	}
	return s.Storage.Query(ctx, sql, args...)
}

// slowClaim is a store on PostgreSQL that has made a claim and does not commit it yet.
type slowClaim struct {
	Storage
	made, commit chan struct{}
}

type slowClaimRow struct {
	ScanRow
	s  *slowClaim
	tx Tx
}

func (s *slowClaim) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	tx, err := s.Begin(ctx)
	if err != nil {
		return failedRow{}
	}
	return slowClaimRow{tx.QueryRow(ctx, sql, args...), s, tx}
}

func (r slowClaimRow) Scan(dest ...any) error {
	defer r.tx.Rollback(context.Background())
	err := r.ScanRow.Scan(dest...)
	close(r.s.made)
	<-r.s.commit
	if err != nil {
		return err
	}
	return r.tx.Commit(context.Background())
}

// claimTimerBy claims a timer for an instance that is about to fire it.
func claimTimerBy(t *testing.T, c *Client, key string) (giveBack func()) {
	t.Helper()
	rows, err := c.timerRows(t.Context(), `key = $2`, key)
	if err != nil || len(rows) != 1 {
		t.Fatal(rows, err)
	}
	hold, err := c.holdTimer(t.Context(), rows[0])
	if err != nil {
		t.Fatal(err)
	}
	d, ok, err := c.claimTimer(t.Context(), rows[0], hold, nil)
	if err != nil || !ok {
		t.Fatalf("%s was not claimed: %v", key, err)
	}
	return func() {
		if !c.releaseTimer(d) {
			t.Error("the claim was not given back")
		}
		hold.end(true)
	}
}

// untilIdle polls and fires until nothing is due that can start.
func (r timersByHand) untilIdle() {
	r.t.Helper()
	for range 10 {
		r.step()
		for len(r.firing) > 0 {
			f := <-r.done
			r.finished(f) // first, or the end of the test waits for it
			if f.err != nil {
				r.t.Fatalf("%s: %v", f.row.key, f.err)
			}
			r.refill()
		}
	}
}

// An instance that stops gives back what it has claimed. Another one may be anywhere in
// its own reads then, and still starts that first.
func TestTimerOrderSurvivesARelease(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, when := range []string{"between the two reads", "after both", "between the read and the claim"} {
			t.Run(when, func(t *testing.T) {
				t.Parallel()
				store := store.Own(t)
				clock := faultschedule.NewClock(timerTestStart)
				stops, goes := openTimerTest(t, timerConfig(store), clock), openTimerTest(t, timerConfig(store), clock)
				log := &noteLog{}
				note := log.note(t)
				at := timerTestStart.Add(-time.Hour)
				for i, name := range []string{"first", "second", "third"} {
					timerSchedule(t, stops, note(name), at.Add(time.Duration(i)*time.Second), name)
				}
				r := timersOf(t, goes, 4)
				switch when {
				case "between the two reads":
					goes.db = &midRead{goes.db, claimTimerBy(t, stops, "first")}
				case "after both":
					giveBack := claimTimerBy(t, stops, "first")
					r.step()
					r.fires()
					giveBack()
				default:
					// It was read before the other instance had it, and the first one is
					// claimed and given back while the second is on its way.
					execResource(t, stops, `UPDATE loom_timers SET fire_at=$1 WHERE key='first'`, timerTestStart.Add(time.Hour))
					r.read(t.Context())
					if err := r.took(<-r.pages); err != nil {
						t.Fatal(err)
					}
					execResource(t, stops, `UPDATE loom_timers SET fire_at=$1 WHERE key='first'`, at)
					claimTimerBy(t, stops, "first")()
				}
				r.untilIdle()
				log.want(t, "first", "second", "third")
			})
		}

		// Many instances that start and stop, each at any moment.
		t.Run("while instances come and go", func(t *testing.T) {
			t.Parallel()
			const lanes, each = 5, 20
			store := store.Own(t)
			var mu sync.Mutex
			last := map[uuid.UUID]int{}
			fired := 0
			cfg := func(pool *pgxpool.Pool) Config {
				cfg := timerConfig(store)
				cfg.DB, cfg.TimerConcurrency = pool, 4
				notes := cfg.Registry.Aggregates[0].Commands
				notes[len(notes)-1].Handle = func(_ context.Context, _ AggregateState, cmd Command) ([]any, error) {
					note := cmd.(*timerNote)
					n, _ := strconv.Atoi(note.Name)
					mu.Lock()
					defer mu.Unlock()
					// One that the stop cut off runs again, and none goes before it.
					if n < last[note.AggregateID] || n > last[note.AggregateID]+lanes {
						t.Errorf("%d after %d to %s", n, last[note.AggregateID], note.AggregateID)
					}
					last[note.AggregateID] = n
					fired++
					return []any{&intentEvent{}}, nil
				}
				return cfg
			}
			seed := openCloseTest(t, cfg(timerPool(t, store, 2)))
			timerBacklogOf(t, seed, lanes*each, lanes, nowUTC().Add(-time.Hour))
			for n := 1; n < lanes; n++ { // as if one before the first had fired
				last[timerBacklogInstance(n)] = n - lanes
			}
			left := func() int { return countResource(t, seed, `SELECT count(*) FROM loom_timers`) }
			var wg sync.WaitGroup
			for i := range 3 {
				pool := timerPool(t, store, 6)
				wg.Go(func() {
					longer := time.Duration(0) // where none has fired in the time that a client had
					for round := 0; left() > 0 && round < 500 && !t.Failed(); round++ {
						before := left()
						c, err := New(cfg(pool))
						if err == nil {
							err = c.Start(context.Background(), time.Millisecond)
						}
						if err != nil {
							t.Error(err)
							return
						}
						// real time: the stop is to come at any moment of what the client does
						time.Sleep(time.Duration(5+(7*round+3*i)%20)*time.Millisecond + longer)
						if err := c.Close(context.Background()); err != nil {
							t.Error(err)
							return
						}
						if left() == before {
							longer = min(2*longer+20*time.Millisecond, 2*time.Second)
						}
					}
				})
			}
			wg.Wait()
			if n := left(); n > 0 {
				t.Errorf("%d timers are left", n)
			}
			t.Logf("%d fires for %d timers", fired, lanes*each)
		})
	})
}

// oldTimer arms a key as v0.223.0 does. It leaves the namespace of a key that is
// armed again as it was.
func oldTimer(t *testing.T, c *Client, cmd Command, at time.Time, key string) {
	t.Helper()
	ns, _ := cmd.CommandTarget()
	data, err := json.Marshal(cmd)
	if err != nil {
		t.Fatal(err)
	}
	execResource(t, c, `
		INSERT INTO loom_timers (service, namespace, key, command_type, command, meta, fire_at, command_version)
		VALUES ($1,$2,$3,$4,$5,'{}',$6,1)
		ON CONFLICT (service, key)
		DO UPDATE SET command_type = EXCLUDED.command_type, command = EXCLUDED.command, meta = EXCLUDED.meta, fire_at = EXCLUDED.fire_at, command_version = EXCLUDED.command_version`,
		c.reg.Service, ns, key, cmd.LoomCommand(), data, at)
}

// bareNote is a timerNote written by hand, without CommandBase: only CommandTarget says where it goes.
type bareNote struct {
	NS   string
	ID   uuid.UUID
	Name string
}

func (n *bareNote) CommandTarget() (string, uuid.UUID) { return n.NS, n.ID }
func (*bareNote) LoomCommand() string                  { return "BareNote" }
func (n *bareNote) Validate() error {
	return (&timerNote{CommandBase: CommandBase{n.ID, n.NS}, Name: n.Name}).Validate()
}

// overriddenNote is one that embeds CommandBase, but may go elsewhere than that says.
type overriddenNote struct {
	CommandBase
	Name       string
	OverrideID *uuid.UUID `json:"override_id,omitempty"`
}

func overridden(n timerNote, base uuid.UUID) *overriddenNote {
	cmd := &overriddenNote{CommandBase: CommandBase{base, n.Namespace}, Name: n.Name}
	if base != n.AggregateID {
		cmd.OverrideID = &n.AggregateID
	}
	return cmd
}

func (n overriddenNote) CommandTarget() (string, uuid.UUID) {
	if n.OverrideID != nil {
		return n.Namespace, *n.OverrideID
	}
	return n.CommandBase.CommandTarget()
}
func (*overriddenNote) LoomCommand() string { return "Overridden" }
func (n *overriddenNote) Validate() error {
	ns, id := n.CommandTarget()
	return (&timerNote{CommandBase: CommandBase{id, ns}, Name: n.Name}).Validate()
}

// bareConfig is timerConfig with the first of them, and overriddenConfig with the second.
func bareConfig(store e2e.ResourceStore) Config {
	return handConfig(store, "BareNote", func() Command { return &bareNote{} })
}

func overriddenConfig(store e2e.ResourceStore) Config {
	return handConfig(store, "Overridden", func() Command { return &overriddenNote{} })
}

func handConfig(store e2e.ResourceStore, name string, command func() Command) Config {
	cfg := timerConfig(store)
	agg := cfg.Registry.Aggregates[0]
	def := *agg.Commands[len(agg.Commands)-1]
	def.Name, def.New = name, command
	agg.Commands = append(agg.Commands, &def)
	return cfg
}

// A key can be armed again for another aggregate instance or namespace while it waits, also in a
// runner that has read it already. It takes its place among the timers of the new one.
func TestARetargetedTimerKeepsTheOrder(t *testing.T) {
	arms := map[string]func(*testing.T, *Client, Command, time.Time, string){"this release": timerSchedule, "v0.223.0": oldTimer}
	for release, arm := range maps.Clone(arms) {
		arms[release+" with a command written by hand"] = func(t *testing.T, c *Client, cmd Command, at time.Time, key string) {
			t.Helper()
			ns, id := cmd.CommandTarget()
			arm(t, c, &bareNote{ns, id, cmd.(*timerNote).Name}, at, key)
		}
		// Only what it overrides changes in the one that moves.
		arms[release+" with a target overridden by hand"] = func(t *testing.T, c *Client, cmd Command, at time.Time, key string) {
			t.Helper()
			note := *cmd.(*timerNote)
			base := note.AggregateID
			if key == "moved" {
				base = timerBacklogInstance(9)
			}
			arm(t, c, overridden(note, base), at, key)
		}
	}
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		type rig struct {
			a, b  *Client // two instances of the service
			log   *noteLog
			to    func(name string) Command // the instance that the key moves to
			from  map[string]func(name string) Command
			at    func(n int) time.Time
			other *noteLog
		}
		// The cases of one release and one move take turns on a store, which begins empty for each.
		rigOf := func(t *testing.T, store e2e.ResourceStore, config func(e2e.ResourceStore) Config) *rig {
			clock := faultschedule.NewClock(timerTestStart)
			r := &rig{a: openTimerTest(t, config(store), clock), b: openTimerTest(t, config(store), clock), log: &noteLog{}, other: &noteLog{},
				at: func(n int) time.Time { return timerTestStart.Add(time.Duration(n-100) * time.Second) }}
			execResource(t, r.a, `DELETE FROM loom_timers`)
			r.to = r.log.note(t)
			r.from = map[string]func(string) Command{
				"aggregate": r.other.note(t),
				"namespace": func(name string) Command {
					cmd := *r.to(name).(*timerNote)
					cmd.Namespace = "another"
					return &cmd
				},
			}
			return r
		}
		for _, from := range []string{"aggregate", "namespace"} {
			for release, arm := range arms {
				config := timerConfig
				if strings.Contains(release, "written by hand") {
					config = bareConfig
				} else if strings.Contains(release, "overridden") {
					config = overriddenConfig
				}
				t.Run(from+" by "+release, func(t *testing.T) {
					t.Parallel()
					store := store.Own(t)
					// One instance fires the first timer. The key was behind nobody, waits in
					// the other instance, and moves behind that first one, at the time it had.
					t.Run("behind one that fires", func(t *testing.T) {
						k := rigOf(t, store, config)
						arm(t, k.a, k.to("first"), k.at(1), "first")
						arm(t, k.a, k.from[from]("moved"), k.at(2), "moved")
						giveBack := claimTimerBy(t, k.a, "first")
						r := timersOf(t, k.b, 4)
						r.read(t.Context())
						if err := r.took(<-r.pages); err != nil {
							t.Fatal(err)
						}
						arm(t, k.a, k.to("moved"), k.at(2), "moved")
						r.untilIdle()
						k.log.want(t)
						giveBack()
						r.untilIdle()
						k.log.want(t, "first", "moved")
					})
					// The runner knows a later timer of the instance that the key moves to.
					t.Run("before one that waits", func(t *testing.T) {
						k := rigOf(t, store, config)
						arm(t, k.a, k.from[from]("moved"), k.at(1), "moved")
						arm(t, k.a, k.to("second"), k.at(2), "second")
						arm(t, k.a, k.to("third"), k.at(3), "third")
						r := timersOf(t, k.b, 4)
						r.read(t.Context())
						if err := r.took(<-r.pages); err != nil {
							t.Fatal(err)
						}
						arm(t, k.a, k.to("moved"), k.at(1), "moved")
						r.untilIdle()
						k.log.want(t, "moved", "second", "third")
						k.other.want(t)
					})
					// One instance is claiming a later timer of the instance that the key moves to, and
					// has not committed that. SQLite's writers take turns by themselves.
					if store.Postgres() {
						t.Run("before one that is being claimed", func(t *testing.T) {
							k := rigOf(t, store, config)
							arm(t, k.a, k.from[from]("moved"), k.at(3), "moved")
							arm(t, k.a, k.to("second"), k.at(2), "second")
							slow := &slowClaim{Storage: k.a.db, made: make(chan struct{}), commit: make(chan struct{})}
							k.a.db = slow
							var giveBack func()
							claimed := make(chan struct{})
							go func() {
								defer close(claimed)
								giveBack = claimTimerBy(t, k.a, "second")
							}()
							<-slow.made
							arm(t, k.b, k.to("moved"), k.at(1), "moved")
							rows, err := k.b.timerRows(t.Context(), `key = 'moved'`)
							if err != nil || len(rows) != 1 {
								t.Fatal(rows, err)
							}
							both := make(chan bool, 1)
							go func() {
								_, ok, err := k.b.claimTimer(t.Context(), rows[0], nil, nil)
								if err != nil {
									t.Error(err)
								}
								both <- ok
							}()
							for waits := 0; waits == 0 && len(both) == 0; {
								waits = countResource(t, k.b, `SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock'`)
							}
							close(slow.commit)
							<-claimed
							if <-both {
								t.Error("two timers of one instance are claimed")
							}
							giveBack()
							timersOf(t, k.b, 4).untilIdle()
							k.log.want(t, "moved", "second")
						})
					}
					// It moves before anybody has read it.
					t.Run("before it is read", func(t *testing.T) {
						k := rigOf(t, store, config)
						gated := &noteLog{}
						k.log, k.to = gated, gated.note(t, "moved")
						defer gated.gates["moved"].release()
						k.from["namespace"] = func(name string) Command {
							cmd := *k.to(name).(*timerNote)
							cmd.Namespace = "another"
							return &cmd
						}
						arm(t, k.a, k.from[from]("moved"), k.at(1), "moved")
						arm(t, k.a, k.to("moved"), k.at(1), "moved")
						arm(t, k.a, k.to("second"), k.at(2), "second")
						r := timersOf(t, k.b, 4)
						r.step()
						r.fires("moved")
						gated.gates["moved"].reached(t, "the timer that moved")
						two := timersOf(t, k.a, 4)
						two.step()
						two.fires()
						gated.gates["moved"].release()
						r.untilIdle()
						gated.want(t, "moved", "second")
					})
				})
			}
		}

		// Many keys move at random while two instances fire.
		t.Run("at random", func(t *testing.T) {
			t.Parallel()
			k := rigOf(t, store.Own(t), timerConfig)
			const keys, targets = 60, 3
			type run struct {
				target int
				name   string
			}
			var mu sync.Mutex
			var ran []run
			var notes []func(string) Command
			for target := range targets {
				notes = append(notes, timerNoteTo(t, func(name string) error {
					mu.Lock()
					defer mu.Unlock()
					ran = append(ran, run{target, name})
					return nil
				}))
			}
			seed := 1
			next := func(n int) int { seed = (seed*1103515245 + 12345) & 0x7fffffff; return seed >> 8 % n }
			dueNow := map[string]run{} // what each key says, and its place
			place := func(key int) string { return fmt.Sprintf("%03d", key) }
			set := func(key int) {
				target := next(targets)
				timerSchedule(t, k.a, notes[target](place(key)), k.at(key/2), place(key)) // two at each time
				dueNow[place(key)] = run{target, place(key)}
			}
			for key := range keys {
				set(key)
			}
			runners := []timersByHand{timersOf(t, k.a, 1), timersOf(t, k.b, 1)}
			for step := 0; countResource(t, k.a, `SELECT count(*) FROM loom_timers`) > 0; step++ {
				if step > 100*keys {
					t.Fatal("not all have fired")
				}
				r := runners[step%2]
				if next(3) == 0 {
					r.poll()
				}
				if len(r.firing) == 0 {
					r.read(t.Context())
					if r.reading != nil {
						if err := r.took(<-r.pages); err != nil {
							t.Fatal(err)
						}
					}
				}
				if key := next(keys); dueNow[place(key)].name != "" && step < 5*keys {
					set(key)
				}
				mu.Lock()
				before := len(ran)
				mu.Unlock()
				r.startOne()
				for len(r.firing) > 0 {
					f := <-r.done
					if f.err != nil {
						t.Fatal(f.err)
					}
					r.finished(f)
				}
				mu.Lock()
				for _, got := range ran[before:] {
					if want := dueNow[got.name]; want != got {
						t.Fatalf("%s ran for %d, it is for %d", got.name, got.target, want.target)
					}
					for name, other := range dueNow {
						if other.target == got.target && name < got.name {
							t.Fatalf("%s ran before %s, which is due before it", got.name, name)
						}
					}
					delete(dueNow, got.name)
				}
				mu.Unlock()
			}
			if len(dueNow) > 0 {
				t.Errorf("%d have not run", len(dueNow))
			}
		})
	})
}
