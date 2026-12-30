package loom

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
)

// Every refusal of an answer is one of the exported errors and no other, and
// a store that fails is none of them.
func TestProductGapG54(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c := workflowClient(t, store)
		ctx := WithMeta(t.Context(), Metadata{Actor: "reviewer"})
		ask := func(t *testing.T, left time.Duration, action string) (uuid.UUID, Approval) {
			t.Helper()
			id := uuid.New()
			a := Approval{Name: "ship", What: "release", Role: "owner", Deadline: time.Now().UTC().Add(left).Truncate(time.Microsecond), AtDeadline: action}
			if err := c.AskApproval(ctx, "Item", "ns", id, a); err != nil {
				t.Fatal(err)
			}
			return id, a
		}
		answer := func(ctx context.Context, id uuid.UUID, name, role string) error {
			_, err := c.AnswerApproval(ctx, "Item", "ns", id, name, ApprovalAnswer{Approve: true, Roles: []string{role}})
			return err
		}
		// refused checks that err is want and none of the other refusals; a
		// nil want is an error that is no refusal.
		refused := func(t *testing.T, err, want error) {
			t.Helper()
			if err == nil {
				t.Fatal("the answer was taken")
			}
			for _, refusal := range []error{ErrNotYourApproval, ErrApprovalMissing, ErrApprovalSettled, ErrApprovalExpired} {
				if got := errors.Is(err, refusal); got != (refusal == want) {
					t.Errorf("%q is %q: %t", err, refusal, got)
				}
			}
		}

		t.Run("missing", func(t *testing.T) {
			refused(t, answer(ctx, uuid.New(), "ship", "owner"), ErrApprovalMissing)
			id, _ := ask(t, time.Hour, AtDeadlineReject)
			refused(t, answer(ctx, id, "other", "owner"), ErrApprovalMissing)
		})

		t.Run("not yours", func(t *testing.T) {
			id, _ := ask(t, time.Hour, AtDeadlineReject)
			refused(t, answer(ctx, id, "ship", "guest"), ErrNotYourApproval)
		})

		t.Run("settled", func(t *testing.T) {
			// an actor may have the name a deadline answers by
			for _, actor := range []string{"reviewer", ApprovalByDeadline} {
				id, a := ask(t, time.Hour, AtDeadlineReject)
				if err := answer(WithMeta(ctx, Metadata{Actor: actor}), id, "ship", "owner"); err != nil {
					t.Fatal(err)
				}
				refused(t, answer(ctx, id, "ship", "owner"), ErrApprovalSettled)
				// answered in time, it stays so once the deadline is past
				rec, err := c.Approval(ctx, "Item", "ns", id, "ship")
				if err != nil {
					t.Fatal(err)
				}
				_, err = rec.Answer("late", ApprovalAnswer{Roles: []string{"owner"}}, a.Deadline.Add(time.Hour))
				refused(t, err, ErrApprovalSettled)
			}

			id, _ := ask(t, time.Hour, AtDeadlineReject)
			if _, err := c.WithdrawApproval(ctx, "Item", "ns", id, "ship", "superseded"); err != nil {
				t.Fatal(err)
			}
			refused(t, answer(ctx, id, "ship", "owner"), ErrApprovalSettled)
		})

		// after the deadline, before the runner has acted on it and after,
		// whatever the approval became
		t.Run("expired", func(t *testing.T) {
			for _, action := range []string{AtDeadlineApprove, AtDeadlineReject, AtDeadlineExpire} {
				id, a := ask(t, -time.Second, action)
				refused(t, answer(ctx, id, "ship", "owner"), ErrApprovalExpired)
				if err := c.settleAtDeadline(ctx, "Item", "ns", id, a.Deadline, []Wait{a.wait()}); err != nil {
					t.Fatal(err)
				}
				if rec, err := c.Approval(ctx, "Item", "ns", id, "ship"); err != nil || !rec.Settled() {
					t.Fatalf("%s: the deadline left %+v (%v)", action, rec, err)
				}
				refused(t, answer(ctx, id, "ship", "owner"), ErrApprovalExpired)
			}
		})

		t.Run("storage", func(t *testing.T) {
			id, _ := ask(t, time.Hour, AtDeadlineReject)
			cancelled, cancel := context.WithCancel(ctx)
			cancel()
			refused(t, answer(cancelled, id, "ship", "owner"), nil)
			if _, err := c.db.Exec(ctx, `DROP TABLE loom_approvals`); err != nil {
				t.Fatal(err)
			}
			refused(t, answer(ctx, id, "ship", "owner"), nil)
		})
	})
}
