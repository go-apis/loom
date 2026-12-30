package loom

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/google/uuid"
)

// An answer and its companion commands are one unit of work: all of it is
// committed, or the approval is as open as it was.
func TestProductGapG57(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		reg := txnRegistry()
		reg.Aggregates[0].Look = func(context.Context) ([]Command, error) { return nil, nil }
		keys, err := LocalKeys(make([]byte, 32)) // disposable test database only
		must(t, err)
		c := openResourceTest(t, Config{DB: store.DB, SQLitePath: store.SQLitePath, Generation: -1, Registry: reg, Keys: keys})
		must(t, c.Migrate(t.Context()))
		ctx := WithMeta(t.Context(), Metadata{Actor: "reviewer"})

		const evidence = "https://ci.example/runs/57"
		yes := ApprovalAnswer{Approve: true, Reason: "tested", Evidence: evidence, Roles: []string{"owner"}}
		approval := Approval{Name: "ship", What: "release", Role: "owner", Deadline: time.Now().UTC().Add(time.Hour).Truncate(time.Microsecond), AtDeadline: AtDeadlineReject}
		ask := func(t *testing.T) ChildRef {
			t.Helper()
			ref := ChildRef{"Item", "ns", uuid.New()}
			must(t, c.AskApproval(ctx, ref.Aggregate, ref.Namespace, ref.ID, approval))
			return ref
		}
		answer := func(ctx context.Context, ref ChildRef, a ApprovalAnswer, cmds ...Command) (*ApprovalRecord, error) {
			return c.AnswerApprovalWith(ctx, ref.Aggregate, ref.Namespace, ref.ID, "ship", a, cmds...)
		}
		// effects counts what commands to the streams have left.
		effects := func(t *testing.T, ids ...uuid.UUID) int {
			t.Helper()
			total := 0
			for _, id := range ids {
				var n int
				must(t, c.db.QueryRow(t.Context(), `
					SELECT (SELECT count(*) FROM loom_events WHERE aggregate_id=$1) + (SELECT count(*) FROM loom_records WHERE id=$1)
					     + (SELECT count(*) FROM loom_t_txn_item WHERE id=$1)`, id).Scan(&n))
				total += n
			}
			return total
		}
		stillOpen := func(t *testing.T, ref ChildRef, ids ...uuid.UUID) {
			t.Helper()
			rec, err := c.Approval(t.Context(), ref.Aggregate, ref.Namespace, ref.ID, "ship")
			if err != nil || rec == nil || rec.Status != ApprovalOpen || rec.AnsweredBy != "" || rec.Reason != "" || rec.Evidence != "" || rec.AnsweredAt != nil {
				t.Fatalf("the approval is %+v (%v), want it open and unanswered", rec, err)
			}
			if d, ok := w04Due(t, c, ref); !ok || !holdsWait(d.Waits, ApprovalWait("ship")) || d.EventPending {
				t.Fatalf("the wait was released: %+v", d)
			}
			if n := effects(t, append(ids, ref.ID)...); n != 0 {
				t.Fatalf("the commands left %d rows", n)
			}
		}
		answered := func(t *testing.T, ref ChildRef, rec *ApprovalRecord, status string) {
			t.Helper()
			stored, err := c.Approval(t.Context(), ref.Aggregate, ref.Namespace, ref.ID, "ship")
			must(t, err)
			for _, r := range []*ApprovalRecord{rec, stored} {
				if r == nil || r.Status != status || r.AnsweredBy != "reviewer" || r.Reason != "tested" || r.Evidence != evidence || r.AnsweredAt == nil {
					t.Fatalf("the answer is %+v", r)
				}
			}
			if d, ok := w04Due(t, c, ref); !ok || holdsWait(d.Waits, ApprovalWait("ship")) || !d.EventPending || !d.Ready {
				t.Fatalf("the loop is not released: %+v", d)
			}
		}

		t.Run("rejected, then retried", func(t *testing.T) {
			ref, note := ask(t), uuid.New()
			rejected := errors.New("the kiln is cold")
			bad := setItem(ref.Namespace, ref.ID, "bad")
			bad.during = func(context.Context) error { return rejected }
			// the first command has written its row when the second rejects
			if rec, err := answer(ctx, ref, yes, writeNote("ns", note, "signed off"), bad); !errors.Is(err, rejected) || rec != nil {
				t.Fatalf("answered %+v: %v", rec, err)
			}
			stillOpen(t, ref, note)

			good := setItem(ref.Namespace, ref.ID, "good")
			good.during = func(context.Context) error {
				stillOpen(t, ref, note) // to everyone else, until the commit
				return nil
			}
			rec, err := answer(ctx, ref, yes, writeNote("ns", note, "signed off"), good)
			must(t, err)
			answered(t, ref, rec, ApprovalApproved)
			if effects(t, note) == 0 || effects(t, ref.ID) == 0 {
				t.Fatal("the commands did nothing")
			}

			// the look reads the evidence
			told := make(chan Looking, 1)
			reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
				if at := LookingAt(ctx); at.ID == ref.ID {
					told <- at
				}
				return nil, nil
			}
			_, err = c.lookDue(ctx, 100)
			must(t, err)
			if len(told) != 1 {
				t.Fatal("the instance was not looked at")
			}
			if a, _ := (<-told).Approval("ship"); a.Evidence != evidence || a.Status != ApprovalApproved {
				t.Errorf("the look was told %+v", a)
			}

			// asked afresh, it has no answer and no evidence
			must(t, c.AskApproval(ctx, ref.Aggregate, ref.Namespace, ref.ID, approval))
			if rec, err := c.Approval(ctx, ref.Aggregate, ref.Namespace, ref.ID, "ship"); err != nil || rec.Settled() || rec.Evidence != "" {
				t.Errorf("asked afresh it is %+v (%v)", rec, err)
			}
		})

		t.Run("refused answer", func(t *testing.T) {
			ref, note := ask(t), uuid.New()
			cmd := writeNote("ns", note, "signed off")
			guest := yes
			guest.Roles = []string{"guest"}
			if _, err := answer(ctx, ref, guest, cmd); !errors.Is(err, ErrNotYourApproval) {
				t.Fatal(err)
			}
			stillOpen(t, ref, note)
			if _, err := answer(ctx, ChildRef{"Item", "ns", uuid.New()}, yes, cmd); !errors.Is(err, ErrApprovalMissing) {
				t.Fatal(err)
			}
			_, err := answer(ctx, ref, yes)
			must(t, err)
			if _, err := answer(ctx, ref, yes, cmd); !errors.Is(err, ErrApprovalSettled) {
				t.Fatal(err)
			}
			if n := effects(t, note); n != 0 {
				t.Fatalf("a refused answer's command left %d rows", n)
			}
		})

		t.Run("conflict", func(t *testing.T) {
			ref, tries := ask(t), 0
			cmd := setItem(ref.Namespace, ref.ID, "again")
			cmd.during = func(context.Context) error {
				if tries++; tries == 1 {
					return &ConflictError{}
				}
				return nil
			}
			no := yes
			no.Approve = false
			rec, err := answer(ctx, ref, no, cmd)
			must(t, err)
			answered(t, ref, rec, ApprovalRejected)
			if tries != 2 {
				t.Errorf("handled %d times", tries)
			}
		})

		t.Run("idempotency key", func(t *testing.T) {
			ref, note := ask(t), uuid.New()
			keyed := func() (context.Context, func() bool) { return WithIdempotencyKey(ctx, "answer-57") }
			cmd := writeNote("ns", note, "signed off")
			first, _ := keyed()
			_, err := answer(first, ref, yes, cmd)
			must(t, err)
			wrote := effects(t, note)
			again, replayed := keyed()
			rec, err := answer(again, ref, yes, cmd)
			must(t, err)
			answered(t, ref, rec, ApprovalApproved)
			if !replayed() || effects(t, note) != wrote {
				t.Error("the repeat ran its commands")
			}
			other := yes
			other.Approve = false
			again, _ = keyed()
			if _, err := answer(again, ref, other, cmd); !errors.Is(err, ErrApprovalSettled) {
				t.Errorf("another answer under the key: %v", err)
			}
			must(t, c.AskApproval(ctx, ref.Aggregate, ref.Namespace, ref.ID, approval))
			again, _ = keyed()
			if _, err := answer(again, ref, yes, cmd); err == nil {
				t.Error("a new request was taken as answered by the old key")
			}
		})

		t.Run("evidence is optional", func(t *testing.T) {
			ref := ask(t)
			rec, err := c.AnswerApproval(ctx, ref.Aggregate, ref.Namespace, ref.ID, "ship", yes)
			must(t, err)
			answered(t, ref, rec, ApprovalApproved)
			ref = ask(t)
			if rec, err := c.AnswerApproval(ctx, ref.Aggregate, ref.Namespace, ref.ID, "ship", ApprovalAnswer{Roles: []string{"owner"}}); err != nil || rec.Evidence != "" {
				t.Errorf("answered %+v: %v", rec, err)
			}
		})

		// a store from before evidence gains the column, and its approvals
		// are answered with it
		t.Run("migration", func(t *testing.T) {
			ref := ask(t)
			_, err := c.db.Exec(ctx, `ALTER TABLE loom_approvals DROP COLUMN evidence`)
			must(t, err)
			plan, err := c.MigrationPlan(ctx)
			if err != nil || len(plan.Changes) != 1 || plan.Changes[0].Object != "loom_approvals.evidence" {
				t.Fatalf("the plan is %+v (%v)", plan, err)
			}
			must(t, c.Migrate(ctx))
			stillOpen(t, ref)
			rec, err := answer(ctx, ref, yes)
			must(t, err)
			answered(t, ref, rec, ApprovalApproved)
		})
	})
}
