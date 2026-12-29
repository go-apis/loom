package loom

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/faultschedule"
	"github.com/google/uuid"
)

func retryEvent(seq int64, namespace string, id uuid.UUID) *Event {
	return &Event{Service: "Lease", Namespace: namespace, AggregateType: "Lease", AggregateID: id, GlobalSeq: seq,
		Version: 1, Type: "LeaseNoted", SchemaVersion: 1, Data: &intentEvent{}}
}

func listRetries(t *testing.T, c *Client, f RetryFilter) []Retry {
	t.Helper()
	page, err := c.Retries(t.Context(), f)
	if err != nil {
		t.Fatal(err)
	}
	return page.Items
}

func oneRetry(t *testing.T, c *Client, f RetryFilter) Retry {
	t.Helper()
	items := listRetries(t, c, f)
	if len(items) != 1 {
		t.Fatalf("%d reactions listed, want one: %+v", len(items), items)
	}
	return items[0]
}

func TestClientRetries(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		// Each subtest that fires a retry has an event of its own, as in a log: one
		// that a retry has settled is not run again.
		clock := faultschedule.NewClock(timerTestStart)
		cfg := timerConfig(store)
		// Both processes do what the subtest scripts.
		var script func(context.Context) error
		react := func(ctx context.Context, _ *Event) ([]Command, error) { return nil, script(ctx) }
		policy := &RetryPolicy{Max: 2, Min: time.Minute, MaxBackoff: time.Hour}
		look := &ReactorDef{Name: "look", Events: []string{"LeaseNoted"}, React: react, Retry: policy}
		other := &ReactorDef{Name: "other", Events: []string{"LeaseNoted"}, React: react, Retry: policy}
		cfg.Registry.Processes = []*ReactorDef{look, other}
		c := openTimerTest(t, cfg, clock)
		arm := func(t *testing.T, p *ReactorDef, evt *Event, cause error, attempts int) {
			t.Helper()
			if err := c.exhausted(t.Context(), "process:"+p.Name, p, evt, cause, attempts); err != nil {
				t.Fatal(err)
			}
		}
		empty := func(t *testing.T) { execResource(t, c, `DELETE FROM loom_timers`) }

		t.Run("what each says", func(t *testing.T) {
			defer empty(t)
			id := uuid.New()
			arm(t, look, retryEvent(7, "ns", id), NotYet("the deploy is rolling out"), 1)
			due := timersByHand{t: t, timerRunner: &timerRunner{c: c}}.dueAt(retryKey("look", retryEvent(7, "ns", id)))
			r := oneRetry(t, c, RetryFilter{})
			if r.NextAt == nil || !r.NextAt.Equal(due) || r.Since.IsZero() {
				t.Errorf("next at %v since %v, want %v", r.NextAt, r.Since, due)
			}
			r.NextAt, r.Since = nil, time.Time{}
			want := Retry{Process: "look", Event: "LeaseNoted", Service: "Lease", Position: 7, Aggregate: "Lease", Namespace: "ns", ID: id,
				MaxAttempts: 2, TotalAttempts: 1, Reason: "the deploy is rolling out", NotYet: true}
			if r != want {
				t.Errorf("got  %+v\nwant %+v", r, want)
			}

			arm(t, other, retryEvent(8, "ns", id), errors.New("connection refused"), 3)
			r = oneRetry(t, c, RetryFilter{Process: "other"})
			if r.NotYet || r.Reason != "connection refused" || r.TotalAttempts != 3 || r.Attempts != 0 {
				t.Errorf("an error: %+v", r)
			}
			// A client without the registry, as the CLI's, says the same.
			bare, err := New(Config{DB: store.DB, SQLitePath: store.SQLitePath, Generation: -1, Registry: &Registry{Service: "Lease"}})
			if err != nil {
				t.Fatal(err)
			}
			defer bare.Close(context.Background())
			if got := oneRetry(t, bare, RetryFilter{Process: "other"}); got.MaxAttempts != 2 || got.Reason != r.Reason {
				t.Errorf("without the registry: %+v", got)
			}
		})

		t.Run("a row of an older release", func(t *testing.T) {
			defer empty(t)
			arm(t, look, retryEvent(1, "ns", uuid.New()), NotYet("cooling"), 1)
			remove := `command - 'not_yet' - 'max_attempts' - 'total_attempts'`
			if !store.Postgres() {
				remove = `json_remove(command, '$.not_yet', '$.max_attempts', '$.total_attempts')`
			}
			execResource(t, c, `UPDATE loom_timers SET command = `+remove)
			if r := oneRetry(t, c, RetryFilter{}); !r.NotYet || r.Reason != "cooling" || r.MaxAttempts != 2 || r.TotalAttempts != 0 {
				t.Errorf("%+v", r)
			}
		})

		t.Run("filters and pages", func(t *testing.T) {
			defer empty(t)
			one, two := uuid.New(), uuid.New()
			for i := range 7 {
				ns, id := "ns", one
				if i >= 4 {
					ns, id = "elsewhere", two
				}
				arm(t, look, retryEvent(int64(i+1), ns, id), NotYet("x"), 1)
			}
			arm(t, other, retryEvent(1, "ns", two), NotYet("x"), 1)
			for _, tc := range []struct {
				f    RetryFilter
				want int
			}{
				{RetryFilter{}, 8}, {RetryFilter{Namespace: "ns"}, 5}, {RetryFilter{Process: "other"}, 1},
				{RetryFilter{Aggregate: "Lease", ID: two}, 4}, {RetryFilter{Namespace: "ns", Aggregate: "Lease", ID: two}, 1},
				{RetryFilter{Aggregate: "Another", ID: two}, 0}, {RetryFilter{Namespace: "n%"}, 0},
				{RetryFilter{Namespace: "elsewhere", Process: "other"}, 0},
			} {
				if got := len(listRetries(t, c, tc.f)); got != tc.want {
					t.Errorf("%+v lists %d, want %d", tc.f, got, tc.want)
				}
			}
			// A command that is due, or a schedule, is no reaction.
			timerSchedule(t, c, timerNoteTo(t, func(string) error { return nil })(""), clock.Now().Add(time.Hour), "loom:schedule:x")

			seen := map[string]int{}
			f := RetryFilter{Limit: 3}
			for pages := 1; ; pages++ {
				page, err := c.Retries(t.Context(), f)
				if err != nil || len(page.Items) > 3 {
					t.Fatalf("%d on a page of 3, %v", len(page.Items), err)
				}
				for _, r := range page.Items {
					seen[fmt.Sprint(r.Process, r.Position)]++
				}
				// What is tried again meanwhile keeps its place.
				execResource(t, c, `UPDATE loom_timers SET fire_at=$1 WHERE namespace='ns'`, clock.Now().Add(time.Duration(pages)*time.Hour))
				if f.After = page.Next; f.After == "" {
					if pages != 3 {
						t.Errorf("%d pages, want 3", pages)
					}
					break
				}
			}
			if len(seen) != 8 {
				t.Errorf("the pages list %v", seen)
			}
			for what, n := range seen {
				if n != 1 {
					t.Errorf("%s is on %d pages", what, n)
				}
			}
			for _, f := range []RetryFilter{{Limit: -1}, {Limit: maxRetryLimit + 1}, {After: "x"}} {
				if _, err := c.Retries(t.Context(), f); err == nil {
					t.Errorf("%+v was accepted", f)
				}
			}
			arm(t, other, retryEvent(9, "long", one), errors.New(strings.Repeat("é", maxRetryReason)), 3)
			if r := oneRetry(t, c, RetryFilter{Namespace: "long"}); len(r.Reason) > maxRetryReason+len("…") || strings.Trim(r.Reason, "é") != "…" {
				t.Errorf("a long reason has %d bytes and ends with %q", len(r.Reason), r.Reason[len(r.Reason)-6:])
			}
		})

		// fire starts the only reaction that waits, and returns once it runs.
		fire := func(t *testing.T, answer func() error) (r timersByHand, g *closeGate) {
			t.Helper()
			r = timersOf(t, c, 1)
			g = newCloseGate(t) // after the runner, whose cleanup waits for the reaction
			script = func(context.Context) error { g.wait(); return answer() }
			execResource(t, c, `UPDATE loom_timers SET fire_at=$1`, clock.Now().Add(-time.Second))
			r.step()
			g.reached(t, "the reaction")
			if got := oneRetry(t, c, RetryFilter{}); !got.Running || got.NextAt != nil {
				t.Fatalf("while it runs: %+v", got)
			}
			return r, g
		}

		t.Run("running, then waiting, then parked", func(t *testing.T) {
			defer empty(t)
			arm(t, look, retryEvent(1, "ns", uuid.New()), NotYet("first"), 1)
			r, g := fire(t, func() error { return errors.New("second") })
			g.release()
			r.ends()
			got := oneRetry(t, c, RetryFilter{})
			if got.Running || got.NextAt == nil || got.NotYet || got.Reason != "second" || got.Attempts != 1 || got.TotalAttempts != 2 {
				t.Fatalf("after it failed: %+v", got)
			}
			r, g = fire(t, func() error { return NotYet("third") })
			g.release()
			r.ends()
			if got := listRetries(t, c, RetryFilter{}); len(got) != 0 {
				t.Fatalf("parked, and still listed: %+v", got)
			}
			if letters, err := c.DeadLetters(t.Context(), 0); err != nil || len(letters) != 1 {
				t.Fatalf("%d dead letters, %v", len(letters), err)
			}
		})

		t.Run("succeeded", func(t *testing.T) {
			arm(t, look, retryEvent(2, "ns", uuid.New()), NotYet("first"), 1)
			r, g := fire(t, func() error { return nil })
			g.release()
			r.ends()
			if got := listRetries(t, c, RetryFilter{}); len(got) != 0 {
				t.Fatalf("still listed: %+v", got)
			}
		})

		t.Run("canceled", func(t *testing.T) {
			evt := retryEvent(3, "ns", uuid.New())
			cancel := func() {
				t.Helper()
				note := timerNoteTo(t, func(string) error { return nil })
				if err := c.Dispatch(t.Context(), WithKey(CancelTimer(note("")), retryKey("look", evt))); err != nil {
					t.Fatal(err)
				}
				if got := listRetries(t, c, RetryFilter{}); len(got) != 0 {
					t.Fatalf("still listed: %+v", got)
				}
			}
			arm(t, look, evt, NotYet("first"), 1)
			cancel()
			// Canceled while it runs, its answer does not bring it back.
			arm(t, look, evt, NotYet("first"), 1)
			r, g := fire(t, func() error { return NotYet("again") })
			cancel()
			g.release()
			r.ends()
			if got := listRetries(t, c, RetryFilter{}); len(got) != 0 {
				t.Fatalf("it came back: %+v", got)
			}
		})

		t.Run("for longer than its lease", func(t *testing.T) {
			defer empty(t)
			arm(t, look, retryEvent(4, "ns", uuid.New()), NotYet("first"), 1)
			r, g := fire(t, func() error { return nil })
			start := clock.Now()
			clock.Jump(2 * timerLease)
			got := oneRetry(t, c, RetryFilter{})
			if store.Postgres() { // another instance may take it now
				if got.Running || got.NextAt == nil || got.NextAt.After(start.Add(timerLease)) {
					t.Errorf("after the lease: %+v", got)
				}
			} else if !got.Running {
				t.Errorf("after the lease: %+v", got)
			}
			g.release()
			r.ends()
		})

		t.Run("claimed by a process that died", func(t *testing.T) {
			if store.Postgres() {
				return // the lease alone decides, as above
			}
			defer empty(t)
			arm(t, look, retryEvent(5, "ns", uuid.New()), NotYet("first"), 1)
			row, err := c.timerRows(t.Context(), `fire_at > now()`)
			if err != nil || len(row) != 1 {
				t.Fatal(row, err)
			}
			hold, err := c.holdTimer(t.Context(), row[0])
			if err != nil {
				t.Fatal(err)
			}
			if _, ok, err := c.claimTimer(t.Context(), row[0], hold, nil); !ok || err != nil {
				t.Fatal(ok, err)
			}
			// As another process sees it, while the file is locked and after.
			unholdTimer(hold.id)
			if got := oneRetry(t, c, RetryFilter{}); !got.Running {
				t.Errorf("while its claim is locked: %+v", got)
			}
			hold.end(false)
			before := timersByHand{t: t, timerRunner: &timerRunner{c: c}}.dueAt(row[0].key)
			got := oneRetry(t, c, RetryFilter{})
			if got.Running || got.NextAt == nil || !got.NextAt.Equal(row[0].at) {
				t.Errorf("after it died: %+v, want due at %s", got, row[0].at)
			}
			// Reading changed nothing.
			if after := (timersByHand{t: t, timerRunner: &timerRunner{c: c}}).dueAt(row[0].key); !after.Equal(before) {
				t.Errorf("the row moved from %s to %s", before, after)
			}
			dir, err := c.timerHoldDir(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(filepath.Join(dir, hold.id)); err != nil {
				t.Error("the claim's file is gone:", err)
			}
			if _, restored, err := c.sweepTimerHolds(t.Context()); err != nil || len(restored) != 1 {
				t.Errorf("restored %v, %v", restored, err)
			}
		})
	})
}

func TestReplaceProtected(t *testing.T) {
	for _, tc := range []struct{ text, value, want string }{
		{"tin 123-45", "123-45", "tin [protected]"},
		{"x123-45x 123-45", "123-45", "x[protected]x [protected]"},
		{"Ann annoyed ANN.", "ann", "[protected] annoyed [protected]."},
		{"ab", "abc", "ab"},
		{"é1 1", "1", "é1 [protected]"},
		{"a.b axb", "a.b", "[protected] axb"},
		{"\xff\xfe\xff\xfe", "\xff\xfe", "[protected][protected]"},
	} {
		if got := replaceProtected(tc.text, tc.value); got != tc.want {
			t.Errorf("%q in %q: %q, want %q", tc.value, tc.text, got, tc.want)
		}
	}
	got := protectedTexts(nil, map[string]any{"a": []any{"x\"y", true, " ", nil}})
	if fmt.Sprintf("%q", got) != `["x\"y" "x\\\"y" "x\\\"y"]` {
		t.Errorf("texts %q", got)
	}
}
