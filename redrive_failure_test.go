package loom

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"
)

// A manual redrive that fails leaves the letter with what failed last, and
// with the recovery that a failure like it has after a ladder redrive.
func TestProductGapG60(t *testing.T) {
	hold := &WorkflowFailure{Class: FailurePermission, Code: "token_revoked", Remedy: "renew the token", Owner: "ops"}
	outage := &WorkflowFailure{Class: FailureDependency, Code: "provider_down", Remedy: "wait for the provider", RetryAt: nowUTC().Add(time.Hour)}
	plain := errors.New("connection refused")

	w05Stores(t, func(t *testing.T, store string) {
		// parked opens a client with a ladder and one letter that failed with first.
		// The process fails with *failure from then on.
		parked := func(t *testing.T, first error, ladder ...time.Duration) (c *Client, failure *error, notified *[]DeadLetter) {
			t.Helper()
			c = workflowClient(t, store)
			c.reg = retentionTestRegistry(c.reg.Service)
			c.ladder = ladder
			failure, notified = &first, &[]DeadLetter{}
			c.onDeadLetter = func(_ context.Context, d DeadLetter) { *notified = append(*notified, d) }
			p := w05Reaction(c, func(context.Context, *Event) ([]Command, error) { return nil, *failure })
			startWorkflow(t, t.Context(), c, "tenant-a", nowUTC())
			if n, err := w05Step(c, p)(t.Context()); err != nil || n != 1 {
				t.Fatalf("reaction: n=%d err=%v", n, err)
			}
			return c, failure, notified
		}
		letter := func(t *testing.T, c *Client) (d DeadLetter, due *time.Time) {
			t.Helper()
			letters, err := c.DeadLetters(t.Context(), 0)
			if err != nil || len(letters) != 1 {
				t.Fatalf("dead letters = %+v %v, want one", letters, err)
			}
			if err := c.db.QueryRow(t.Context(), `SELECT redrive_at FROM loom_dead_letters WHERE id=$1`, letters[0].ID).Scan(&due); err != nil {
				t.Fatal(err)
			}
			return letters[0], due
		}
		redrive := func(t *testing.T, c *Client, id int64, want error) {
			t.Helper()
			if err := c.RedriveDeadLetter(t.Context(), id); !errors.Is(err, want) {
				t.Fatalf("redrive = %v, want %v", err, want)
			}
		}
		// ladderRedrive makes the letter's turn on the ladder due and takes it.
		ladderRedrive := func(t *testing.T, c *Client) {
			t.Helper()
			w05Exec(t, c, `UPDATE loom_dead_letters SET redrive_at=$1 WHERE redrive_at IS NOT NULL`, nowUTC().Add(-time.Minute))
			must(t, c.redriveDue(t.Context()))
		}

		t.Run("the latest failure is kept", func(t *testing.T) {
			c, failure, _ := parked(t, hold)
			was, _ := letter(t, c)
			if !reflect.DeepEqual(was.Failure, hold) {
				t.Fatalf("parked with %+v, want %+v", was.Failure, hold)
			}
			doubt := &EffectInDoubtError{}
			for _, tc := range []struct {
				cause error
				class *WorkflowFailure
			}{
				{outage, outage},
				{plain, nil},
				{doubt, reactionWorkflowFailure(doubt)},
				{Persistent(hold), hold},
			} {
				*failure = tc.cause
				redrive(t, c, was.ID, tc.cause)
				want := was
				want.Error, want.Failure = tc.cause.Error(), tc.class
				if got, _ := letter(t, c); !reflect.DeepEqual(got, want) {
					t.Fatalf("letter = %+v (%+v), want %+v (%+v)", got, got.Failure, want, want.Failure)
				}
			}

			*failure = outage
			w := httptest.NewRecorder()
			c.HTTPHandler().ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodPost,
				"/dead_letters/"+strconv.FormatInt(was.ID, 10)+"/redrive", nil))
			if got, _ := letter(t, c); w.Code != http.StatusUnprocessableEntity || !reflect.DeepEqual(got.Failure, outage) {
				t.Fatalf("over HTTP: %d %s, letter %+v", w.Code, w.Body, got)
			}

			*failure = nil
			must(t, c.RedriveDeadLetter(t.Context(), was.ID))
			if letters, err := c.DeadLetters(t.Context(), 0); err != nil || len(letters) != 0 {
				t.Fatalf("healed, but kept %+v %v", letters, err)
			}
		})

		t.Run("a failure that needs an operator leaves the ladder", func(t *testing.T) {
			for name, cause := range map[string]error{"classified": hold, "persistent": Persistent(plain)} {
				t.Run(name, func(t *testing.T) {
					c, failure, notified := parked(t, plain, time.Hour, time.Hour)
					was, due := letter(t, c)
					if due == nil {
						t.Fatal("parked off the ladder")
					}
					*failure = cause
					redrive(t, c, was.ID, cause)
					got, due := letter(t, c)
					if due != nil || got.Redrives != 0 || got.Error != cause.Error() {
						t.Fatalf("letter = %+v, due %v", got, due)
					}
					must(t, c.notifyDeadLetters(t.Context()))
					if len(*notified) != 1 || !reflect.DeepEqual((*notified)[0], got) {
						t.Fatalf("notified of %+v, want %+v", *notified, got)
					}
				})
			}
		})

		t.Run("a passing failure takes the ladder", func(t *testing.T) {
			c, failure, _ := parked(t, hold, time.Hour, 3*time.Hour)
			was, due := letter(t, c)
			if due != nil {
				t.Fatalf("a hold is due %v", due)
			}
			*failure = plain
			redrive(t, c, was.ID, plain)
			got, due := letter(t, c)
			if due == nil || time.Until(*due) < 50*time.Minute || time.Until(*due) > 70*time.Minute || got.Redrives != 0 {
				t.Fatalf("letter = %+v, due %v, want the ladder's first step", got, due)
			}
			// failing again neither spends a step nor moves the one it waits for
			redrive(t, c, was.ID, plain)
			if got, again := letter(t, c); again == nil || !again.Equal(*due) || got.Redrives != 0 {
				t.Fatalf("letter = %+v, due %v, want still %v", got, again, due)
			}
			// a hold after the first step resumes with the second
			ladderRedrive(t, c)
			*failure = hold
			redrive(t, c, was.ID, hold)
			*failure = plain
			redrive(t, c, was.ID, plain)
			if got, due = letter(t, c); due == nil || time.Until(*due) < 2*time.Hour || got.Redrives != 1 {
				t.Fatalf("letter = %+v, due %v, want the ladder's second step", got, due)
			}
			// and a spent ladder stays spent
			ladderRedrive(t, c)
			redrive(t, c, was.ID, plain)
			if got, due = letter(t, c); due != nil || got.Redrives != 2 {
				t.Fatalf("letter = %+v, due %v, want a spent ladder", got, due)
			}
		})

		t.Run("a submission under way is waited for", func(t *testing.T) {
			until := nowUTC().Add(20 * time.Second).Truncate(time.Millisecond)
			pending := &effectSubmissionPending{doubt: &EffectInDoubtError{}, until: until}
			c, failure, _ := parked(t, hold, time.Hour)
			was, _ := letter(t, c)
			*failure = pending
			redrive(t, c, was.ID, pending)
			got, due := letter(t, c)
			if due == nil || !due.Equal(until) || got.Redrives != 0 || got.Failure == nil || got.Failure.Code != "effect_acceptance_unknown" {
				t.Fatalf("letter = %+v (%+v), due %v, want %v", got, got.Failure, due, until)
			}
			ladderRedrive(t, c)
			if got, due := letter(t, c); due == nil || !due.Equal(until) || got.Redrives != 0 {
				t.Fatalf("after the ladder's: %+v, due %v", got, due)
			}

			// with no ladder nothing would take it then, so it is the operator's
			c, failure, notified := parked(t, hold)
			was, _ = letter(t, c)
			*failure = pending
			redrive(t, c, was.ID, pending)
			must(t, c.notifyDeadLetters(t.Context()))
			if _, due := letter(t, c); due != nil || len(*notified) != 1 {
				t.Fatalf("due %v, notified of %+v", due, *notified)
			}
		})

		t.Run("a timer", func(t *testing.T) {
			c := workflowClient(t, store)
			c.ladder = []time.Duration{time.Hour}
			must(t, c.parkTimer(t.Context(), c.db, "later", "Gone", 1, []byte(`{}`), hold))
			was, _ := letter(t, c)
			err := c.RedriveDeadLetter(t.Context(), was.ID)
			if got, due := letter(t, c); err == nil || got.Error != err.Error() || got.Error == was.Error || due == nil {
				t.Fatalf("redrive = %v, letter = %+v, due %v", err, got, due)
			}
		})

		t.Run("a caller's deadline", func(t *testing.T) {
			c, _, _ := parked(t, hold)
			was, _ := letter(t, c)
			c.process("submitWork").React = func(ctx context.Context, _ *Event) ([]Command, error) {
				<-ctx.Done()
				return nil, outage
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			if err := c.RedriveDeadLetter(ctx, was.ID); !errors.Is(err, outage) {
				t.Fatalf("redrive = %v", err)
			}
			if got, _ := letter(t, c); !reflect.DeepEqual(got.Failure, outage) {
				t.Fatalf("letter = %+v", got)
			}
		})

		t.Run("no delivery failed", func(t *testing.T) {
			c, _, _ := parked(t, hold, time.Hour)
			was, _ := letter(t, c)
			unchanged := func(t *testing.T, err error, says string) {
				t.Helper()
				if err == nil || !strings.Contains(err.Error(), says) {
					t.Fatalf("redrive = %v, want %q", err, says)
				}
				if got, due := letter(t, c); !reflect.DeepEqual(got, was) || due != nil {
					t.Fatalf("letter = %+v, due %v, want %+v", got, due, was)
				}
			}
			ctx, cancel := context.WithCancel(t.Context())
			c.process("submitWork").React = func(ctx context.Context, _ *Event) ([]Command, error) {
				cancel()
				return nil, ctx.Err()
			}
			unchanged(t, c.RedriveDeadLetter(ctx, was.ID), "context canceled")

			slots := &processSlots{taken: make(chan struct{}, 1)}
			c.processSlots = map[string]*processSlots{"submitWork": slots}
			must(t, slots.take(t.Context()))
			ctx, cancel = context.WithTimeout(t.Context(), 50*time.Millisecond)
			defer cancel()
			err := c.RedriveDeadLetter(ctx, was.ID)
			unchanged(t, err, "ProcessConcurrency")
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("redrive = %v, want the deadline's error", err)
			}

			for runner, says := range map[string]string{"projection:board": "no redrive", "process:submitWork (replay)": "unknown process"} {
				w05Exec(t, c, `UPDATE loom_dead_letters SET runner=$1`, runner)
				was.Runner = runner
				unchanged(t, c.RedriveDeadLetter(t.Context(), was.ID), says)
			}
		})
	})
}
