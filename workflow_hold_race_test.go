package loom

import (
	"context"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
)

// gateStorage calls at before each statement and each commit ("COMMIT") of a
// client, which waits for as long as the call does.
type gateStorage struct {
	Storage
	at func(sql string)
}

func (s *gateStorage) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	s.at(sql)
	return s.Storage.Query(ctx, sql, args...)
}

func (s *gateStorage) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	s.at(sql)
	return s.Storage.QueryRow(ctx, sql, args...)
}

func (s *gateStorage) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	s.at(sql)
	return s.Storage.Exec(ctx, sql, args...)
}

func (s *gateStorage) Begin(ctx context.Context) (Tx, error) {
	tx, err := s.Storage.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &gateTx{Tx: tx, at: s.at}, nil
}

type gateTx struct {
	Tx
	at   func(sql string)
	held bool // the transaction holds an instance
}

func (tx *gateTx) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	tx.at(sql)
	tx.held = tx.held || isHold(sql)
	return tx.Tx.Exec(ctx, sql, args...)
}

func (tx *gateTx) Commit(ctx context.Context) error {
	if tx.held {
		tx.at("COMMIT")
	}
	return tx.Tx.Commit(ctx)
}

func isHold(sql string) bool   { return strings.Contains(sql, "UPDATE loom_loop_due SET parked=true") }
func isCommit(sql string) bool { return sql == "COMMIT" }
func isTurn(sql string) bool {
	return strings.Contains(sql, "SELECT clock_timestamp() FROM loom_loop_due")
}
func isClaim(sql string) bool { return strings.Contains(sql, "WITH due AS MATERIALIZED") }

// gate stops whoever comes to it until it is opened.
type gate struct {
	reached, opened chan struct{}
	reach, open     sync.Once
}

func newGate() *gate { return &gate{reached: make(chan struct{}), opened: make(chan struct{})} }

func (g *gate) stop() { g.reach.Do(func() { close(g.reached) }); <-g.opened }
func (g *gate) pass() { g.open.Do(func() { close(g.opened) }) }

// TestAnOldBuildCannotLeaveAHold: build C has no loop of Item, and holds its
// instances. It is stopped in the midst of that. Build B, which has the loop and
// declares no version, takes over and looks for held rows. Only then does C go on.
// Every instance is released and looked at, with no restart of B.
//
// It needs PostgreSQL, and fails without LOOM_TEST_PG: SQLite has one process.
func TestAnOldBuildCannotLeaveAHold(t *testing.T) {
	if os.Getenv("LOOM_TEST_PG") == "" {
		t.Fatal("this test needs a PostgreSQL server at LOOM_TEST_PG")
	}
	// It waits for PostgreSQL's own limits, in real time, so its cases run
	// beside each other and beside other tests.
	t.Parallel()
	const instances, before = 10, 2 // before C is stopped, it holds two
	for name, tc := range map[string]struct {
		stop  func(sql string) bool // where C stops
		nth   int                   // the time it comes there
		holds int                   // that C commits
		lost  bool                  // C stays there until all are looked at
	}{
		"before it holds a row":              {stop: isHold, nth: before + 1, holds: before},
		"before it commits a hold":           {stop: isCommit, nth: before + 1, holds: before + 1},
		"before a commit, beyond its leases": {stop: isCommit, nth: before + 1, holds: before, lost: true},
		"before it claims":                   {stop: isClaim, nth: 1, holds: 0},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store := e2e.ResourceStore{DB: checkpointPG(t, nil)}
			ctx, cancel := context.WithTimeout(t.Context(), 100*time.Second)
			defer cancel()
			item := loopAt{name: "Item"}
			r := newVersionRig(t, store, item)
			for range instances {
				r.begin("Item")
			}
			count := func(what string) (n int) {
				t.Helper()
				if err := r.pool.QueryRow(ctx, `SELECT count(*) FROM `+what).Scan(&n); err != nil {
					t.Fatal(err)
				}
				return n
			}
			start := func(at func(sql string), loops ...loopAt) {
				t.Helper()
				cfg := r.config(loops...)
				cfg.Logger = slog.New(slog.DiscardHandler)
				c, err := New(cfg)
				if err != nil {
					t.Fatal(err)
				}
				c.db = &gateStorage{Storage: c.db, at: at}
				if err := c.Start(ctx, 50*time.Millisecond); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					end, cancel := context.WithTimeout(context.Background(), 20*time.Second)
					defer cancel()
					if err := c.Close(end); err != nil {
						t.Error(err)
					}
				})
			}
			wait := func(g *gate, what string) {
				t.Helper()
				select {
				case <-g.reached:
				case <-ctx.Done():
					t.Fatalf("never %s", what)
				}
			}

			old, checked := newGate(), newGate()
			defer old.pass()
			defer checked.pass()
			var mu sync.Mutex
			times, turns := 0, 0
			// C is about to hold after it was stopped, or has come to its last claim.
			resumed, last := newGate(), newGate()
			start(func(sql string) {
				mu.Lock()
				hit := false
				if tc.stop(sql) {
					times++
					hit = times == tc.nth
				}
				if isTurn(sql) {
					turns++
				}
				end := turns == instances
				mu.Unlock()
				if end {
					last.reach.Do(func() { close(last.reached) })
				}
				if hit {
					old.stop()
				} else if isHold(sql) {
					resumed.reach.Do(func() { close(resumed.reached) })
				}
			}, loopAt{name: "Node"})
			wait(old, "stopped C")

			// B has looked for held rows once when it first claims.
			start(func(sql string) {
				if isClaim(sql) {
					checked.stop()
				}
			}, item)
			wait(checked, "checked")

			if tc.lost {
				// The server ends C's transaction. Then the lease runs out.
				unlocked, cancel := context.WithTimeout(ctx, 30*time.Second)
				defer cancel()
				if _, err := r.pool.Exec(unlocked, `UPDATE loom_loop_due SET leased_until=now()-interval '1 second', lease_worker_until=NULL WHERE leased_until IS NOT NULL`); err != nil {
					t.Fatalf("C's transaction still has the row: %v", err)
				}
				checked.pass()
				for count(`loom_loop_due WHERE looked_at IS NULL`) > 0 {
					if ctx.Err() != nil {
						t.Fatal("B did not look at all")
					}
					pause(ctx)
				}
			}
			old.pass()
			if tc.holds == 0 {
				wait(resumed, "claimed after B took over") // B claims nothing before that
			}
			if tc.lost {
				wait(last, "went through its batch")
			}
			checked.pass()

			end := time.Now().Add(30 * time.Second) // as ADR 0022 says
			for {
				left := count(`loom_loop_due WHERE looked_at IS NULL OR parked OR version_hold IS NOT NULL`)
				if left == 0 {
					break
				}
				if time.Now().After(end) {
					t.Fatalf("%d of %d instances stayed held or were not looked at", left, instances)
				}
				pause(ctx)
			}
			if held, released := count(`loom_workflow_audit WHERE action='hold'`), count(`loom_workflow_audit WHERE action='release'`); held != tc.holds || released != held {
				t.Errorf("%d holds and %d releases, want %d of each", held, released, tc.holds)
			}
			if looks := r.lookedAt(); len(looks) < instances || slices.ContainsFunc(looks, func(l string) bool { return l != "Item@1" }) {
				t.Errorf("looks %v", looks)
			}
		})
	}
}

func pause(ctx context.Context) {
	select {
	case <-ctx.Done():
	case <-time.After(20 * time.Millisecond):
	}
}

func (r *versionRig) lookedAt() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.looks)
}

// TestAnInstanceThatFellSilentLooksForHolds: an instance whose beats stopped
// counting for the others was not the newest meanwhile, whatever it thinks. An
// older build may have held rows, so it looks for them as after a takeover.
func TestAnInstanceThatFellSilentLooksForHolds(t *testing.T) {
	c := backgroundClient(t, checkpointPG(t, nil), &Registry{Service: "silent"}, nil)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	c.gen = generation{n: 10}
	ready := make(chan struct{})
	c.setBeatReady(ready)
	c.beatNudge = make(chan struct{})
	done := make(chan struct{})
	go func() { defer close(done); c.runInstances(ctx, time.Minute, ready) }() // beats only when nudged, or after 5 s
	defer func() { cancel(); <-done }()
	<-ready
	if !c.askHolds.Swap(false) {
		t.Fatal("it does not look for holds when it starts")
	}
	// The second nudge is taken once the beat of the first has ended. That of the
	// second has written its row then, and does not do so after the UPDATE below.
	beat := func() {
		t.Helper()
		for range 2 {
			last := c.beatAt.Load()
			select {
			case c.beatNudge <- struct{}{}:
			case <-ctx.Done():
				t.Fatal("no beat")
			}
			for c.beatAt.Load() == last {
				if ctx.Err() != nil {
					t.Fatal("the beat does not end")
				}
				time.Sleep(time.Millisecond)
			}
		}
	}
	beat()
	if c.askHolds.Load() {
		t.Fatal("it looks for holds at each beat")
	}
	if _, err := c.pool.Exec(ctx, `UPDATE loom_instances SET seen_at = seen_at - interval '1 minute'`); err != nil {
		t.Fatal(err)
	}
	beat()
	if !c.askHolds.Load() {
		t.Error("its row had expired, and it does not look for holds")
	}
}
