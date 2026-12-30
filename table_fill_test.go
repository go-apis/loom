package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/e2e"
)

// fillState folds like sqtState and tells the test of each stream loaded,
// at the first event it folds.
type fillState struct {
	sqtState
	loaded func()
}

func (s *fillState) Fold(event string, data any) error {
	if s.loaded != nil {
		s.loaded()
		s.loaded = nil
	}
	return s.sqtState.Fold(event, data)
}

// fillRegistry declares Thing with its @table, or as it was before it had one.
func fillRegistry(table bool, loaded func()) *Registry {
	reg := sqtRegistry(sqtColumns)
	reg.Projections = nil
	reg.Aggregates[0].NewState = func() AggregateState { return &fillState{loaded: loaded} }
	reg.Tables = reg.Tables[:1]
	reg.Tables[0].Values = func(state EntityState) []any { return sqtValues(&state.(*fillState).sqtState) }
	if !table {
		reg.Tables = nil
	}
	return reg
}

type fillFixture struct {
	before *Client // the build without the @table, which writes no rows
	loads  int
	onLoad func(n int) // called on the nth load since migrate began
	c      *Client
}

// migrate runs Migrate, cancelled at the nth stream it loads (0: never),
// and answers how many it loaded.
func (f *fillFixture) migrate(t *testing.T, cancelAt int, also func(n int)) (int, error) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	f.loads, f.onLoad = 0, func(n int) {
		if also != nil {
			also(n)
		}
		if n == cancelAt {
			cancel()
		}
	}
	defer func() { f.onLoad = nil }()
	err := f.c.Migrate(ctx)
	return f.loads, err
}

func (f *fillFixture) set(t *testing.T, c *Client, ns string, id uuid.UUID, n int64) {
	t.Helper()
	if err := c.Dispatch(t.Context(), &sqtSetThing{NS: ns, ID: id, State: sqtState{N: n}}); err != nil {
		t.Fatal(err)
	}
}

func (f *fillFixture) count(t *testing.T, query string) (n int) {
	t.Helper()
	if err := f.before.db.QueryRow(t.Context(), query).Scan(&n); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	return n
}

// progress reads the durable record of the fill.
func (f *fillFixture) progress(t *testing.T) (filled int, completed bool) {
	t.Helper()
	if err := f.before.db.QueryRow(t.Context(), `SELECT rows_filled, completed_at IS NOT NULL FROM loom_table_fills
		WHERE service='sqt' AND table_name='loom_t_sqt_thing'`).Scan(&filled, &completed); err != nil {
		t.Fatal(err)
	}
	return filled, completed
}

func (f *fillFixture) row(t *testing.T, ns string, id uuid.UUID) (n, version int64) {
	t.Helper()
	if err := f.before.db.QueryRow(t.Context(), `SELECT n, loom_version FROM loom_t_sqt_thing
		WHERE service='sqt' AND namespace=$1 AND id=$2`, ns, id).Scan(&n, &version); err != nil {
		t.Fatalf("row %s/%s: %v", ns, id, err)
	}
	return n, version
}

// wrong counts the streams whose row is missing or not at their head. Every
// stream of the test holds in n the version it is at.
func (f *fillFixture) wrong(t *testing.T) int {
	t.Helper()
	return f.count(t, `SELECT count(*) FROM (SELECT namespace, aggregate_id, max(version) AS head FROM loom_events
			WHERE service='sqt' GROUP BY namespace, aggregate_id) e
		LEFT JOIN loom_t_sqt_thing t ON t.service='sqt' AND t.namespace=e.namespace AND t.id=e.aggregate_id
		WHERE t.id IS NULL OR t.n <> e.head OR t.loom_version <> e.head`)
}

// Migrate stopped while it fills a new aggregate table goes on where it
// stopped when it runs again, and takes over nothing written meanwhile.
func TestProductGapG49(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		const batch = tableFillBatch
		const small, large = 3, 2*batch + 100
		id := func(i int) uuid.UUID { return uuid.MustParse(fmt.Sprintf("10000000-0000-0000-0000-%012d", i)) }

		f := &fillFixture{}
		open := func(reg *Registry) *Client {
			return openResourceTest(t, Config{DB: store.DB, SQLitePath: store.SQLitePath, Generation: -1, Registry: reg})
		}
		f.before = open(fillRegistry(false, nil))
		if err := f.before.Migrate(t.Context()); err != nil {
			t.Fatal(err)
		}
		data, err := json.Marshal(sqtSet{N: 1})
		if err != nil {
			t.Fatal(err)
		}
		var events []string
		add := func(ns string, id uuid.UUID) {
			events = append(events, fmt.Sprintf("('sqt', '%s', 'Thing', '%s', 1, 'Set', '%s')", ns, id, data))
		}
		add("a", uuid.Nil) // an id like any other, and the lowest
		for i := 1; i < small; i++ {
			add("a", id(i))
		}
		for i := range large {
			add("b", id(i))
		}
		if _, err := f.before.db.Exec(t.Context(), "INSERT INTO loom_events (service, namespace, aggregate_type, aggregate_id, version, type, data) VALUES "+
			strings.Join(events, ", ")); err != nil {
			t.Fatal(err)
		}

		f.c = open(fillRegistry(true, func() {
			f.loads++
			if hook := f.onLoad; hook != nil {
				hook(f.loads)
			}
		}))

		// stopped in the second batch of b: what is done is on record
		stopAt := small + batch + 50
		if _, err := f.migrate(t, stopAt, nil); !errors.Is(err, context.Canceled) {
			t.Fatalf("interrupted Migrate: %v", err)
		}
		if n := f.count(t, `SELECT count(*) FROM loom_t_sqt_thing`); n < small+batch || n >= stopAt {
			t.Fatalf("%d rows after the interruption, want %d..%d", n, small+batch, stopAt-1)
		}
		if filled, completed := f.progress(t); filled != small+batch || completed {
			t.Fatalf("after the interruption: %d filled, completed %v, want the %d of the finished batches", filled, completed, small+batch)
		}

		// written meanwhile: by this build, to a stream with a row and to one
		// without; by the build from before, which writes no row, to a
		// stream with one and to a new one behind where the fill stopped
		filled, unfilled, behind, fresh := id(5), id(large-5), id(6), uuid.MustParse("00000000-0000-0000-0000-000000000001")
		f.set(t, f.c, "b", filled, 2)
		f.set(t, f.c, "b", unfilled, 2)
		f.set(t, f.before, "b", behind, 2)
		f.set(t, f.before, "b", fresh, 1)
		if n, v := f.row(t, "b", behind); n != 1 || v != 1 {
			t.Fatalf("the old build wrote the row: n %d at version %d", n, v)
		}

		// stopped again, at the last stream of the last batch
		left := f.wrong(t)
		if left <= batch || left >= 2*batch {
			t.Fatalf("%d streams left, want two batches of them", left)
		}
		if n, err := f.migrate(t, left, nil); !errors.Is(err, context.Canceled) || n != left {
			t.Fatalf("Migrate interrupted at its last stream: loaded %d of %d: %v", n, left, err)
		}
		if _, completed := f.progress(t); completed {
			t.Fatal("completed before the last batch was")
		}
		if n := f.wrong(t); n == 0 {
			t.Fatal("nothing left for the last run")
		}

		// the last run loads what is left, and a command that writes a
		// stream between its load and its fill wins
		f.set(t, f.before, "b", id(7), 2)
		left = f.wrong(t)
		raced := false
		n, err := f.migrate(t, 0, func(int) {
			if _, completed := f.progress(t); completed {
				t.Error("completed while streams were being filled")
			}
			if !raced { // b's first stale stream is id(7), at version 2
				raced = true
				f.set(t, f.c, "b", id(7), 3)
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		// the racing command loads id(7) too
		if !raced || n != left+1 {
			t.Fatalf("resumed Migrate loaded %d streams, want the %d left and the command's one", n, left)
		}
		if n := f.wrong(t); n != 0 {
			t.Fatalf("%d streams have no row at their head", n)
		}
		for id, want := range map[uuid.UUID]int64{filled: 2, unfilled: 2, behind: 2, fresh: 1, id(7): 3} {
			if n, v := f.row(t, "b", id); n != want || v != want {
				t.Fatalf("%s: n %d at version %d, want %d", id, n, v, want)
			}
		}
		if _, completed := f.progress(t); !completed {
			t.Fatal("the fill is not on record as completed")
		}

		// done is done: the next Migrate loads nothing
		if n, err := f.migrate(t, 0, nil); err != nil || n != 0 {
			t.Fatalf("Migrate after the fill loaded %d streams: %v", n, err)
		}

		// a table from an older loom, whose interrupted fill left no record
		for _, q := range []string{`DELETE FROM loom_table_fills`, fmt.Sprintf(`DELETE FROM loom_t_sqt_thing WHERE id='%s'`, unfilled)} {
			if _, err := f.before.db.Exec(t.Context(), q); err != nil {
				t.Fatal(err)
			}
		}
		if n, err := f.migrate(t, 0, nil); err != nil || n != 1 || f.wrong(t) != 0 {
			t.Fatalf("Migrate over a table with no record loaded %d streams, want 1: %v", n, err)
		}

		// a table dropped and made anew is filled anew
		if _, err := f.before.db.Exec(t.Context(), `DROP TABLE loom_t_sqt_thing`); err != nil {
			t.Fatal(err)
		}
		if _, err := f.migrate(t, 0, nil); err != nil || f.wrong(t) != 0 {
			t.Fatalf("Migrate over a dropped table: %v", err)
		}
		if filled, completed := f.progress(t); filled != small+large+1 || !completed {
			t.Fatalf("new table: %d filled, completed %v, want %d", filled, completed, small+large+1)
		}
	})
}
