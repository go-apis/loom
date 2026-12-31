package loom

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"
)

// g18Bus hands its subscriber's handler to the test.
type g18Bus struct {
	Bus
	handle func(context.Context, *Envelope) error
}

func (b *g18Bus) Subscribe(_ context.Context, _ string, handle func(context.Context, *Envelope) error) error {
	b.handle = handle
	return nil
}

// A delivery that succeeds without a call that failed before retires that
// failure, and nothing else.
func TestProductGapG18(t *testing.T) {
	refused := errors.New("refused")
	notify := func(ctx context.Context) error {
		return Do(ctx, "notify", func(context.Context) error { return refused })
	}
	journal := func(t *testing.T, c *Client) map[[2]string]EffectRecord {
		t.Helper()
		rows, err := c.Effects(t.Context(), "", 0)
		if err != nil {
			t.Fatal(err)
		}
		out := map[[2]string]EffectRecord{}
		for _, r := range rows {
			out[[2]string{r.Scope, r.Key}] = r
		}
		return out
	}
	// superseded checks that a failure was retired with its history.
	superseded := func(t *testing.T, before, after EffectRecord) {
		t.Helper()
		if before.Status != "failed" || before.Error == "" || before.SettledAt == nil {
			t.Fatalf("not a failure to begin with: %+v", before)
		}
		before.Status = "superseded"
		if !reflect.DeepEqual(before, after) {
			t.Fatalf("effect = %+v, want %+v", after, before)
		}
	}
	failing := func(t *testing.T, c *Client, want int64) {
		t.Helper()
		d := c.Health(t.Context())
		if d.FailedEffects == nil || *d.FailedEffects != (want > 0) ||
			slices.Contains(d.Actions, "Inspect failed effects in Issues.") != (want > 0) {
			t.Fatalf("health = %+v, want %d failed effects", d, want)
		}
		if st, err := c.Status(t.Context()); err != nil || st.EffectsFailed != want {
			t.Fatalf("status = %+v %v, want %d failed effects", st, err, want)
		}
	}
	step := func(t *testing.T, c *Client, p *ReactorDef) {
		t.Helper()
		if _, err := w05Step(c, p)(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	one := func(t *testing.T, c *Client) EffectRecord {
		t.Helper()
		rows := journal(t, c)
		if len(rows) != 1 {
			t.Fatalf("journal = %+v, want one effect", rows)
		}
		for _, r := range rows {
			return r
		}
		return EffectRecord{}
	}

	w05Stores(t, func(t *testing.T, store string) {
		open := func(t *testing.T, react func(context.Context, *Event) ([]Command, error)) (*Client, *ReactorDef) {
			t.Helper()
			c := workflowClient(t, store)
			c.reg = retentionTestRegistry(c.reg.Service)
			return c, w05Reaction(c, react)
		}

		t.Run("redrive", func(t *testing.T) {
			var react func(context.Context) error
			c, p := open(t, func(ctx context.Context, _ *Event) ([]Command, error) { return nil, react(ctx) })
			other := *p
			other.Name = "otherWork"
			c.reg.Processes = append(c.reg.Processes, &other)
			startWorkflow(t, t.Context(), c, "tenant-a", nowUTC())
			startWorkflow(t, t.Context(), c, "tenant-a", nowUTC())
			react = func(ctx context.Context) error {
				_ = Do(ctx, "notify/second", func(context.Context) error { return errors.New("second refused") })
				return notify(ctx)
			}
			step(t, c, p)
			step(t, c, &other)
			letters, err := c.DeadLetters(t.Context(), 0)
			if err != nil || len(letters) != 4 {
				t.Fatalf("dead letters = %+v %v, want 4", letters, err)
			}
			scopeOf := func(l DeadLetter) string {
				var evt Event
				if err := json.Unmarshal(l.Envelope, &evt); err != nil {
					t.Fatal(err)
				}
				return withEffectScope(t.Context(), c, c.process(l.Runner[len("process:"):]), &evt).Value(effectScopeKey{}).(*effectScope).scope
			}
			scope := scopeOf(letters[0])
			w05Exec(t, c, `INSERT INTO loom_effects (service, scope, key, status, error, in_doubt_at) VALUES ($1,$2,'submit','running','reply lost',now())`, c.reg.Service, scope)
			before := journal(t, c)
			failing(t, c, 8)

			// a delivery that fails retires nothing
			react = func(context.Context) error { return errors.New("still down") }
			if err := c.RedriveDeadLetter(t.Context(), letters[0].ID); err == nil {
				t.Fatal("the redrive succeeded")
			}
			if after := journal(t, c); !reflect.DeepEqual(before, after) {
				t.Fatalf("a failed redrive changed the journal: %+v, want %+v", after, before)
			}

			react = func(context.Context) error { return nil }
			if err := c.RedriveDeadLetter(t.Context(), letters[0].ID); err != nil {
				t.Fatal(err)
			}
			after := journal(t, c)
			if len(after) != len(before) {
				t.Fatalf("journal = %+v, want %+v", after, before)
			}
			for id, was := range before {
				if id[0] == scope && id[1] != "submit" {
					superseded(t, was, after[id])
				} else if !reflect.DeepEqual(was, after[id]) {
					t.Errorf("effect outside the delivery, or in doubt = %+v, want %+v", after[id], was)
				}
			}
			failing(t, c, 6)
			if rows, err := c.Effects(t.Context(), "superseded", 0); err != nil || len(rows) != 2 {
				t.Fatalf("superseded effects = %+v %v, want 2", rows, err)
			}
			for _, l := range letters[1:] {
				if err := c.RedriveDeadLetter(t.Context(), l.ID); err != nil {
					t.Fatal(err)
				}
			}
			failing(t, c, 0)
			doubt := [2]string{scope, "submit"}
			if got := journal(t, c)[doubt]; !reflect.DeepEqual(got, before[doubt]) {
				t.Fatalf("effect in doubt = %+v, want %+v", got, before[doubt])
			}
		})

		t.Run("a failure that the successful delivery met stays", func(t *testing.T) {
			c, p := open(t, func(ctx context.Context, _ *Event) ([]Command, error) {
				_ = notify(ctx)
				return nil, nil
			})
			startWorkflow(t, t.Context(), c, "tenant-a", nowUTC())
			step(t, c, p)
			if got := one(t, c); got.Status != "failed" || got.Error != refused.Error() {
				t.Fatalf("effect = %+v", got)
			}
			failing(t, c, 1)
		})

		t.Run("the effect left the schema", func(t *testing.T) {
			c, p := open(t, func(ctx context.Context, _ *Event) ([]Command, error) { return nil, notify(ctx) })
			startWorkflow(t, t.Context(), c, "tenant-a", nowUTC())
			step(t, c, p)
			before := one(t, c)
			p.Effects, p.React = nil, func(context.Context, *Event) ([]Command, error) { return nil, nil }
			letters, err := c.DeadLetters(t.Context(), 0)
			if err != nil || len(letters) != 1 {
				t.Fatalf("dead letters = %+v %v", letters, err)
			}
			if err := c.RedriveDeadLetter(t.Context(), letters[0].ID); err != nil {
				t.Fatal(err)
			}
			superseded(t, before, one(t, c))
		})

		t.Run("a later delivery can make the call", func(t *testing.T) {
			for _, reconciled := range []bool{false, true} {
				works, calls := false, 0
				var call func(context.Context) error
				if reconciled {
					call = func(ctx context.Context) error {
						_, err := OnceReconciled(ctx, "submit", nil, func(context.Context, EffectIntent) (string, error) {
							if calls++; works {
								return "job", nil
							}
							return "", EffectNotExecuted(refused)
						}, func(context.Context, EffectIntent) (string, EffectAcceptance, error) { return "", EffectUnknown, nil })
						return err
					}
				} else {
					call = func(ctx context.Context) error {
						return Do(ctx, "submit", func(context.Context) error {
							if calls++; works {
								return nil
							}
							return refused
						})
					}
				}
				react := call
				c, p := open(t, func(ctx context.Context, _ *Event) ([]Command, error) { return nil, react(ctx) })
				startWorkflow(t, t.Context(), c, "tenant-a", nowUTC())
				step(t, c, p)
				react = func(context.Context) error { return nil }
				w05Exec(t, c, `DELETE FROM loom_checkpoints`) // so that the event is delivered again
				step(t, c, p)
				if got := one(t, c); got.Status != "superseded" {
					t.Fatalf("effect = %+v", got)
				}
				made := calls
				works, react = true, call
				w05Exec(t, c, `DELETE FROM loom_checkpoints`)
				step(t, c, p)
				if got := one(t, c); got.Status != "done" || calls != made+1 || got.Attempts != made+1 {
					t.Fatalf("reconciled=%t: effect = %+v after %d calls, want done after %d", reconciled, got, calls, made+1)
				}
			}
		})

		// every other way in which a delivery comes to its end
		failOnce := func() func(context.Context, *Event) ([]Command, error) {
			tries := 0
			return func(ctx context.Context, _ *Event) ([]Command, error) {
				if tries++; tries == 1 {
					return nil, notify(ctx)
				}
				return nil, nil
			}
		}
		retired := func(t *testing.T, c *Client) {
			t.Helper()
			if got := one(t, c); got.Status != "superseded" || got.Error != refused.Error() || got.Attempts != 1 || got.SettledAt == nil {
				t.Fatalf("effect = %+v", got)
			}
			failing(t, c, 0)
		}
		t.Run("immediate retry", func(t *testing.T) {
			c, p := open(t, failOnce())
			startWorkflow(t, t.Context(), c, "tenant-a", nowUTC())
			step(t, c, p)
			retired(t, c)
		})
		t.Run("durable retry", func(t *testing.T) {
			react := notify
			c, p := open(t, func(ctx context.Context, _ *Event) ([]Command, error) { return nil, react(ctx) })
			p.Retry = &RetryPolicy{Max: 2, Min: time.Hour, MaxBackoff: time.Hour}
			_, seq := startWorkflow(t, t.Context(), c, "tenant-a", nowUTC())
			step(t, c, p)
			before := one(t, c)
			react = func(context.Context) error { return nil }
			w05Exec(t, c, `UPDATE loom_timers SET fire_at=now() - interval '1 second'`)
			if at, err := c.fireOwnRetry(t.Context(), retryKey(p.Name, &Event{Service: c.reg.Service, GlobalSeq: seq}), c.inTx); err != nil || !at.IsZero() {
				t.Fatalf("retry is due at %s: %v", at, err)
			}
			superseded(t, before, one(t, c))
		})
		t.Run("foreign event", func(t *testing.T) {
			c, p := open(t, failOnce())
			bus := &g18Bus{}
			c.bus = bus
			if err := c.subscribeForeign(t.Context(), p, p.Events); err != nil {
				t.Fatal(err)
			}
			if err := bus.handle(t.Context(), &Envelope{Service: "elsewhere", GlobalSeq: 7, Type: "Started", SchemaVersion: 1, Data: json.RawMessage(`{}`)}); err != nil {
				t.Fatal(err)
			}
			retired(t, c)
		})
		t.Run("replay", func(t *testing.T) {
			c, p := open(t, func(ctx context.Context, _ *Event) ([]Command, error) { return nil, notify(ctx) })
			startWorkflow(t, t.Context(), c, "tenant-a", nowUTC())
			step(t, c, p)
			first := one(t, c)
			p.React = failOnce()
			if res, err := c.ReplayProcess(t.Context(), p.Name, ReplayOptions{}); err != nil || res.Reacted != 1 {
				t.Fatalf("replay = %+v %v", res, err)
			}
			rows := journal(t, c)
			if len(rows) != 2 {
				t.Fatalf("journal = %+v, want 2 effects", rows)
			}
			for id, r := range rows {
				if id[0] == first.Scope {
					if !reflect.DeepEqual(r, first) {
						t.Errorf("the replay changed the first pass's effect: %+v, want %+v", r, first)
					}
				} else if r.Status != "superseded" {
					t.Errorf("the replay's effect = %+v", r)
				}
			}
		})
	})
}
