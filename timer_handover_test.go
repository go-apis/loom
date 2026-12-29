package loom

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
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

type refusedRow struct{}

func (refusedRow) Scan(...any) error { return errors.New("the connection was lost") }

func (s *refusedHandOver) QueryRow(ctx context.Context, sql string, args ...any) (row ScanRow) {
	if strings.Contains(sql, "WITH fired AS") {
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
