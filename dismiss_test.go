package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/google/uuid"
)

func operator(ctx context.Context, name string) context.Context {
	return WithMeta(ctx, Metadata{Actor: name})
}

// dismissTest is a client that is not started, so that only the test acts, with
// a process that does what react says.
func dismissTest(t *testing.T, store e2e.ResourceStore, react func(context.Context, *Event) ([]Command, error), set func(*Config)) *Client {
	t.Helper()
	cfg := closeConfig(store)
	cfg.Registry.Processes = []*ReactorDef{{Name: "react", Events: []string{"LeaseNoted"}, Effects: []string{"pay"}, React: react}}
	if set != nil {
		set(&cfg)
	}
	return openCloseTest(t, cfg)
}

// parkOne parks a delivery and answers the letter's ID.
func parkOne(t *testing.T, c *Client, evt *Event, cause error) int64 {
	t.Helper()
	if err := c.park(t.Context(), "process:react", evt, cause); err != nil {
		t.Fatal(err)
	}
	return int64(countResource(t, c, `SELECT max(id) FROM loom_dead_letters`))
}

// loggedEvents adds n events of an instance to the log, and answers them as a process gets them.
func loggedEvents(t *testing.T, c *Client, n int, aggregate uuid.UUID) (all []*Event) {
	t.Helper()
	for range n {
		if err := c.Dispatch(t.Context(), &intentCommand{CommandBase: CommandBase{Namespace: "ns", AggregateID: aggregate}}); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := c.readLog(t.Context(), c.db, 0, n)
	if err != nil || len(raw) != n {
		t.Fatalf("%d events, %v", len(raw), err)
	}
	for _, evt := range raw {
		if evt, err = c.decodeEvent(t.Context(), evt); err != nil {
			t.Fatal(err)
		}
		all = append(all, evt)
	}
	return all
}

func openLetters(t *testing.T, c *Client) []int64 {
	t.Helper()
	letters, err := c.DeadLetters(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	ids := []int64{}
	for _, l := range letters {
		ids = append(ids, l.ID)
	}
	return ids
}

func dismissedLetters(t *testing.T, c *Client) []DismissedDeadLetter {
	t.Helper()
	page, err := c.DismissedDeadLetters(t.Context(), DismissedFilter{})
	if err != nil {
		t.Fatal(err)
	}
	return page.Items
}

func TestDismissDeadLetter(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		var reacted atomic.Int64
		var told []int64
		var onTold func(DeadLetter)
		c := dismissTest(t, store, func(context.Context, *Event) ([]Command, error) {
			reacted.Add(1)
			return nil, errors.New("still broken")
		}, func(cfg *Config) {
			cfg.RedriveLadder = []time.Duration{time.Nanosecond}
			cfg.OnDeadLetter = func(_ context.Context, l DeadLetter) {
				told = append(told, l.ID)
				if onTold != nil {
					onTold(l)
				}
			}
		})
		ctx := operator(t.Context(), " ada ")
		aggregate := uuid.New()
		logged := loggedEvents(t, c, 5, aggregate)
		id := parkOne(t, c, logged[0], errors.New("the bank is closed"))

		t.Run("refusals", func(t *testing.T) {
			for name, test := range map[string]struct {
				ctx    context.Context
				id     int64
				reason string
				want   error
			}{
				"no reason":  {ctx, id, " \n", ErrDismissReason},
				"no actor":   {t.Context(), id, "x", ErrDismissActor},
				"blank name": {operator(ctx, "  "), id, "x", ErrDismissActor},
				"unknown ID": {ctx, id + 1000, "x", ErrNoDeadLetter},
			} {
				if out, err := c.DismissDeadLetter(test.ctx, test.id, test.reason); !errors.Is(err, test.want) || out != nil {
					t.Errorf("%s: %+v, %v", name, out, err)
				}
			}
			if err := c.RedriveDeadLetter(ctx, id+1000); !errors.Is(err, ErrNoDeadLetter) {
				t.Errorf("redriving an unknown ID: %v", err)
			}
			if open, gone := openLetters(t, c), dismissedLetters(t, c); len(open) != 1 || len(gone) != 0 {
				t.Errorf("open %v, dismissed %+v", open, gone)
			}
		})

		t.Run("the record", func(t *testing.T) {
			before, err := c.DeadLetters(ctx, 0)
			if err != nil {
				t.Fatal(err)
			}
			out, err := c.DismissDeadLetter(ctx, id, " the order was refunded ")
			if err != nil {
				t.Fatal(err)
			}
			if out.AlreadyDismissed || out.Handled || out.Note != "" || len(out.EffectsInDoubt) != 0 {
				t.Errorf("answered %+v", out)
			}
			// Again, by another and for another reason: the first one stands.
			again, err := c.DismissDeadLetter(operator(ctx, "bob"), id, "tidying up")
			if err != nil || !again.AlreadyDismissed {
				t.Fatalf("again: %+v, %v", again, err)
			}
			list := dismissedLetters(t, c)
			if len(list) != 1 {
				t.Fatalf("listed: %+v", list)
			}
			for _, got := range []DismissedDeadLetter{out.DismissedDeadLetter, again.DismissedDeadLetter, list[0]} {
				l := before[0]
				if got.DismissedBy != "ada" || got.Reason != "the order was refunded" || time.Since(got.DismissedAt).Abs() > time.Minute ||
					got.ID != l.ID || got.Runner != l.Runner || string(got.Envelope) != string(l.Envelope) || got.Error != l.Error ||
					got.Attempts != l.Attempts || got.Redrives != l.Redrives || !got.ParkedAt.Equal(l.ParkedAt) {
					t.Errorf("got  %+v\nfrom %+v", got, l)
				}
			}
		})

		t.Run("it is gone from the rest", func(t *testing.T) {
			if open := openLetters(t, c); len(open) != 0 {
				t.Errorf("open: %v", open)
			}
			if store.Postgres() { // Status reads pg_locks
				if st, err := c.Status(ctx); err != nil || st.DeadLetters != 0 {
					t.Errorf("status: %+v, %v", st, err)
				}
			}
			if err := c.RedriveDeadLetter(ctx, id); !errors.Is(err, ErrDeadLetterDismissed) {
				t.Errorf("redriven: %v", err)
			}
			// The control is a letter that is due for the ladder as it was.
			other := parkOne(t, c, logged[1], errors.New("x"))
			for _, sweep := range []func(context.Context) error{c.redriveDue, c.notifyDeadLetters} {
				if err := sweep(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			if n := reacted.Load(); n != 1 || len(told) != 1 || told[0] != other {
				t.Errorf("%d redrives, and OnDeadLetter told of %v; want only %d", n, told, other)
			}
		})

		t.Run("while OnDeadLetter is told of others", func(t *testing.T) {
			c.ladder = nil
			first, second := parkOne(t, c, logged[2], errors.New("x")), parkOne(t, c, logged[3], errors.New("x"))
			told = nil
			onTold = func(l DeadLetter) {
				if _, err := c.DismissDeadLetter(ctx, first+second-l.ID, "both at once"); err != nil {
					t.Error(err)
				}
			}
			defer func() { onTold = nil }()
			if err := c.notifyDeadLetters(t.Context()); err != nil || len(told) != 1 {
				t.Errorf("told of %v, %v", told, err)
			}
		})

		t.Run("pages", func(t *testing.T) {
			for range 3 {
				if _, err := c.DismissDeadLetter(ctx, parkOne(t, c, logged[4], errors.New("x")), "x"); err != nil {
					t.Fatal(err)
				}
			}
			all, after, got := dismissedLetters(t, c), "", []int64{}
			for {
				page, err := c.DismissedDeadLetters(ctx, DismissedFilter{Limit: 2, After: after})
				if err != nil || len(page.Items) == 0 || len(page.Items) > 2 {
					t.Fatalf("%+v, %v", page, err)
				}
				for _, d := range page.Items {
					got = append(got, d.ID)
				}
				if after = page.Next; after == "" {
					break
				}
			}
			if len(all) != 5 || len(got) != 5 {
				t.Fatalf("%d in all, paged %v", len(all), got)
			}
			for i := range all {
				if all[i].ID != got[i] || i > 0 && all[i].DismissedAt.After(all[i-1].DismissedAt) {
					t.Errorf("paged %v, listed %+v", got, all)
				}
			}
			for _, f := range []DismissedFilter{{Limit: -1}, {Limit: 1001}, {After: "x"}} {
				if _, err := c.DismissedDeadLetters(ctx, f); err == nil {
					t.Errorf("%+v is taken", f)
				}
			}
		})

		t.Run("a letter of each other kind", func(t *testing.T) {
			// A durable retry that could not be fired has no process as its runner.
			evt := retryEvent(9, "ns", aggregate)
			evt.Service = "billing"
			raw, err := c.sealedEnvelope(t.Context(), c.db, evt)
			if err != nil {
				t.Fatal(err)
			}
			record, err := json.Marshal(retryRecord{Process: "gone", Event: raw})
			if err != nil {
				t.Fatal(err)
			}
			if err := c.parkRetryRaw(t.Context(), dueTimer{key: retryKey("gone", evt), cmd: record}, raw, "retry for unknown process gone"); err != nil {
				t.Fatal(err)
			}
			for runner, envelope := range map[string]string{
				"projection:view":        `{"type":"LeaseNoted","service":"Lease","global_seq":1}`,
				"timer":                  `{"timer_key":"k","command_type":"NoteLease","command":{}}`,
				"process:react (replay)": `{"type":"LeaseNoted","service":"Lease","global_seq":77}`,
				"retry":                  `{"retry_key":"of an older release"}`,
			} {
				execResource(t, c, `INSERT INTO loom_dead_letters (service, runner, envelope, error, attempts) VALUES ('Lease', $1, $2, 'x', 1)`, runner, []byte(envelope))
			}
			execResource(t, c, `INSERT INTO loom_effects (service, scope, key, status) VALUES
				('Lease', 'replay:some/process:react/Lease:77', 'pay', 'running'), ('Lease', 'replay:some/process:react/Lease:777', 'pay', 'running')`)
			for _, l := range openLetters(t, c) {
				out, err := c.DismissDeadLetter(ctx, l, "x")
				if err != nil {
					t.Fatal(err)
				}
				if want := out.Runner == "retry" && strings.Contains(string(out.Envelope), "billing"); out.Handled != want {
					t.Errorf("%s: handled %v", out.Runner, out.Handled)
				}
				if want := strings.HasSuffix(out.Runner, "(replay)"); want != (len(out.EffectsInDoubt) == 1) || want != (out.Note != "") {
					t.Errorf("%s: %+v", out.Runner, out)
				}
			}
			if done, err := c.alreadyProcessed(t.Context(), "gone", "billing:9"); err != nil || !done {
				t.Errorf("the retry's delivery is not handled, %v", err)
			}
		})

		t.Run("Reset is what deletes the records", func(t *testing.T) {
			if len(dismissedLetters(t, c)) == 0 {
				t.Fatal("none to delete")
			}
			if _, err := c.Reset(t.Context()); err != nil {
				t.Fatal(err)
			}
			if left := dismissedLetters(t, c); len(left) != 0 {
				t.Errorf("left: %+v", left)
			}
		})
	})
}

func TestDismissRacesARedrive(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		var react atomic.Pointer[func(context.Context) error]
		script := func(f func(context.Context) error) { react.Store(&f) }
		run := func(ctx context.Context, _ *Event) ([]Command, error) { return nil, (*react.Load())(ctx) }
		c := dismissTest(t, store, run, nil)
		other := dismissTest(t, store, run, nil) // another instance
		ctx := operator(t.Context(), "ada")
		var seq int64
		park := func(t *testing.T) int64 {
			seq++
			return parkOne(t, c, retryEvent(seq, "ns", uuid.New()), errors.New("x"))
		}
		// blocked starts a redrive and answers once its reaction runs.
		blocked := func(t *testing.T, id int64, answer error) (g *closeGate, done chan error) {
			g, done = newCloseGate(t), make(chan error, 1)
			script(func(context.Context) error { g.wait(); return answer })
			go func() { done <- c.RedriveDeadLetter(context.Background(), id) }()
			g.reached(t, "the reaction")
			return g, done
		}
		refused := func(t *testing.T, id int64) {
			t.Helper()
			if out, err := other.DismissDeadLetter(ctx, id, "x"); !errors.Is(err, ErrDeadLetterRedriving) {
				t.Fatalf("dismissed under a running redrive: %+v, %v", out, err)
			}
			if open := openLetters(t, c); len(open) != 1 || open[0] != id {
				t.Fatalf("open: %v, want %d", open, id)
			}
		}

		t.Run("a redrive that succeeds", func(t *testing.T) {
			id := park(t)
			g, done := blocked(t, id, nil)
			refused(t, id)
			if err := other.RedriveDeadLetter(ctx, id); !errors.Is(err, ErrDeadLetterRedriving) {
				t.Errorf("a second redrive beside it: %v", err)
			}
			g.release()
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			if _, err := other.DismissDeadLetter(ctx, id, "x"); !errors.Is(err, ErrNoDeadLetter) {
				t.Errorf("dismissed after it was delivered: %v", err)
			}
			if gone := dismissedLetters(t, c); len(gone) != 0 {
				t.Errorf("on record: %+v", gone)
			}
		})

		t.Run("a redrive that fails gives the letter back", func(t *testing.T) {
			id := park(t)
			broken := errors.New("still broken")
			g, done := blocked(t, id, broken)
			refused(t, id)
			g.release()
			if err := <-done; !errors.Is(err, broken) {
				t.Fatal(err)
			}
			if _, err := other.DismissDeadLetter(ctx, id, "x"); err != nil {
				t.Error(err)
			}
		})

		t.Run("a redrive longer than its lease", func(t *testing.T) {
			c.redriveLease = 2 * time.Second
			defer func() { c.redriveLease = redriveLease }()
			id := park(t)
			g, done := blocked(t, id, nil)
			for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(200 * time.Millisecond) {
				refused(t, id)
			}
			g.release()
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		})

		t.Run("a redrive that loses its claim is stopped", func(t *testing.T) {
			c.redriveLease = 2 * time.Second
			defer func() { c.redriveLease = redriveLease }()
			id := park(t)
			entered := make(chan struct{})
			script(func(ctx context.Context) error { close(entered); <-ctx.Done(); return ctx.Err() })
			done := make(chan error, 1)
			go func() { done <- c.RedriveDeadLetter(context.Background(), id) }()
			<-entered
			execResource(t, c, `UPDATE loom_dead_letters SET redrive_claim='another'`)
			select {
			case err := <-done:
				if !errors.Is(err, errRedriveLost) {
					t.Errorf("it answered %v", err)
				}
			case <-time.After(30 * time.Second):
				t.Fatal("it went on")
			}
			refused(t, id) // the other's claim stands
			execResource(t, c, `UPDATE loom_dead_letters SET redriving_until=now() - make_interval(secs => 1)`)
			if _, err := other.DismissDeadLetter(ctx, id, "its process died"); err != nil {
				t.Errorf("a claim that lapsed: %v", err)
			}
		})

		t.Run("the ladder leaves a claimed letter as it is", func(t *testing.T) {
			other.ladder = []time.Duration{time.Hour}
			defer func() { other.ladder = nil }()
			id := park(t)
			g, done := blocked(t, id, errors.New("x"))
			execResource(t, c, `UPDATE loom_dead_letters SET redrive_at=now() - make_interval(secs => 1)`)
			if err := other.redriveDue(t.Context()); err != nil {
				t.Fatal(err)
			}
			if n := countResource(t, c, `SELECT redrives FROM loom_dead_letters`); n != 0 {
				t.Errorf("%d steps of the ladder are spent", n)
			}
			g.release()
			<-done
			if _, err := c.DismissDeadLetter(ctx, id, "x"); err != nil {
				t.Error(err)
			}
		})

		t.Run("at the same time", func(t *testing.T) {
			var ran atomic.Int64
			script(func(context.Context) error { ran.Add(1); return nil })
			outcomes := map[string]int{}
			for i := range 40 {
				id := park(t)
				ran.Store(0)
				var wg sync.WaitGroup
				var redriven, dismissed error
				start := make(chan struct{})
				wg.Go(func() {
					<-start
					time.Sleep(time.Duration(i%4) * 300 * time.Microsecond)
					redriven = c.RedriveDeadLetter(ctx, id)
				})
				wg.Go(func() { <-start; _, dismissed = other.DismissDeadLetter(ctx, id, "x") })
				close(start)
				wg.Wait()
				record := countResource(t, c, `SELECT count(*) FROM loom_dismissed_letters WHERE id=$1`, id)
				open := len(openLetters(t, c))
				switch {
				case redriven == nil && ran.Load() == 1 && record == 0 && open == 0 &&
					(errors.Is(dismissed, ErrDeadLetterRedriving) || errors.Is(dismissed, ErrNoDeadLetter)):
					outcomes["redriven"]++
				case dismissed == nil && ran.Load() == 0 && record == 1 && open == 0 && errors.Is(redriven, ErrDeadLetterDismissed):
					outcomes["dismissed"]++
				default:
					t.Fatalf("round %d: ran %d times (%v), %d records (%v), %d open", i, ran.Load(), redriven, record, dismissed, open)
				}
			}
			t.Log(outcomes)
		})

		t.Run("two dismissals at the same time", func(t *testing.T) {
			for range 20 {
				id := park(t)
				var wg sync.WaitGroup
				answers := make([]*Dismissal, 4)
				for i := range answers {
					wg.Go(func() {
						out, err := []*Client{c, other}[i%2].DismissDeadLetter(operator(t.Context(), fmt.Sprint(i)), id, "x")
						if err != nil {
							t.Error(err)
						}
						answers[i] = out
					})
				}
				wg.Wait()
				if t.Failed() {
					return
				}
				first := 0
				for _, a := range answers {
					if !a.AlreadyDismissed {
						first++
					}
					if a.DismissedBy != answers[0].DismissedBy {
						t.Errorf("by %s and by %s", a.DismissedBy, answers[0].DismissedBy)
					}
				}
				if first != 1 {
					t.Errorf("%d of them were the first", first)
				}
			}
		})
	})
}
