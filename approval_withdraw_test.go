package loom

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

// An open approval can be withdrawn, by its look or a client. That ends its
// wait and takes it off the open ones at once, and of an answer and a
// withdrawal one stands.
func TestProductGapG25(t *testing.T) {
	for _, store := range w04bStores {
		t.Run(store, func(t *testing.T) {
			c := workflowClient(t, store)
			ctx := t.Context()
			def := c.reg.Aggregates[0]
			operator := WithMeta(ctx, Metadata{Actor: "operator"})
			approval := Approval{Name: "ship", What: "release", Role: "owner", Deadline: time.Now().UTC().Add(time.Hour).Truncate(time.Microsecond), AtDeadline: AtDeadlineApprove}

			ask := func(t *testing.T) ChildRef {
				t.Helper()
				ref := ChildRef{"Item", "ns", uuid.New()}
				if err := c.AskApproval(ctx, ref.Aggregate, ref.Namespace, ref.ID, approval); err != nil {
					t.Fatal(err)
				}
				return ref
			}
			answer := func(ref ChildRef) error {
				_, err := c.AnswerApproval(WithMeta(ctx, Metadata{Actor: "reviewer"}), ref.Aggregate, ref.Namespace, ref.ID, "ship", ApprovalAnswer{Approve: true, Reason: "tested", Roles: []string{"owner"}})
				return err
			}
			withdraw := func(ref ChildRef) error {
				_, err := c.WithdrawApproval(operator, ref.Aggregate, ref.Namespace, ref.ID, "ship", "superseded")
				return err
			}
			// stands checks the record, the open approvals and the wait, which
			// must all agree.
			stands := func(t *testing.T, ref ChildRef, status, by, reason string) {
				t.Helper()
				a, err := c.Approval(ctx, ref.Aggregate, ref.Namespace, ref.ID, "ship")
				if err != nil || a == nil || a.Status != status || a.AnsweredBy != by || a.Reason != reason || a.Settled() != (a.AnsweredAt != nil) {
					t.Fatalf("approval is %+v (%v), want %s by %q for %q", a, err, status, by, reason)
				}
				listed := func(status string) bool {
					list, err := c.Approvals(ctx, ApprovalQuery{Namespace: ref.Namespace, Status: status, ID: ref.ID})
					if err != nil {
						t.Fatal(err)
					}
					return len(list) == 1
				}
				open := status == ApprovalOpen
				if !listed(status) || listed("") != open {
					t.Fatalf("a %s approval: listed as such=%t, among the open=%t", status, listed(status), listed(""))
				}
				if d, _ := w04Due(t, c, ref); holdsWait(d.Waits, ApprovalWait("ship")) != open {
					t.Fatalf("a %s approval has the waits %+v", status, d.Waits)
				}
			}
			// look makes the instance's look at once.
			look := func(t *testing.T, ref ChildRef, fn func(context.Context) error) {
				t.Helper()
				if err := c.WakeLoop(ctx, ref.Aggregate, ref.Namespace, ref.ID); err != nil {
					t.Fatal(err)
				}
				looks := 0
				def.Look = func(ctx context.Context) ([]Command, error) {
					if LookingAt(ctx).ID != ref.ID {
						return nil, nil
					}
					looks++
					return nil, fn(ctx)
				}
				if _, err := c.lookDue(ctx, 100); err != nil || looks != 1 {
					t.Fatalf("made %d looks: %v", looks, err)
				}
			}

			t.Run("client", func(t *testing.T) {
				ref := ask(t)
				if _, err := c.WithdrawApproval(operator, ref.Aggregate, ref.Namespace, ref.ID, "ship", " "); err == nil {
					t.Error("withdrawn for no reason")
				}
				if _, err := c.WithdrawApproval(operator, ref.Aggregate, ref.Namespace, ref.ID, "other", "superseded"); err == nil {
					t.Error("withdrew an approval nobody asked for")
				}
				stands(t, ref, ApprovalOpen, "", "")
				rec, err := c.WithdrawApproval(operator, ref.Aggregate, ref.Namespace, ref.ID, "ship", "superseded")
				if err != nil || rec.Status != ApprovalWithdrawn || rec.Reason != "superseded" || !rec.AnsweredAt.Before(rec.Deadline) {
					t.Fatalf("withdrew %+v: %v", rec, err)
				}
				stands(t, ref, ApprovalWithdrawn, "operator", "superseded")
				if d, _ := w04Due(t, c, ref); !d.EventPending || !d.Ready {
					t.Errorf("the loop is not told: %+v", d)
				}
				if err := answer(ref); err == nil || !strings.Contains(err.Error(), "withdrawn already") {
					t.Errorf("late answer: %v", err)
				}
				if err := withdraw(ref); err == nil {
					t.Error("withdrawn twice")
				}
				look(t, ref, func(ctx context.Context) error {
					told := LookingAt(ctx)
					if a, ok := told.Approval("ship"); !ok || a.Status != ApprovalWithdrawn || a.Reason != "superseded" || len(told.Waiting)+len(told.Expired) != 0 {
						t.Errorf("the look was told %+v", told)
					}
					return nil
				})
				// its deadline changes nothing either
				if err := c.settleAtDeadline(ctx, ref.Aggregate, ref.Namespace, ref.ID, approval.Deadline.Add(time.Second), []Wait{approval.wait()}); err != nil {
					t.Fatal(err)
				}
				stands(t, ref, ApprovalWithdrawn, "operator", "superseded")
			})

			t.Run("client after the deadline", func(t *testing.T) {
				ref := ChildRef{"Item", "ns", uuid.New()}
				late := approval
				late.Deadline = time.Now().UTC().Add(-time.Second)
				if err := c.AskApproval(ctx, ref.Aggregate, ref.Namespace, ref.ID, late); err != nil {
					t.Fatal(err)
				}
				if err := withdraw(ref); err == nil {
					t.Error("withdrawn after its deadline")
				}
				stands(t, ref, ApprovalOpen, "", "")
			})

			t.Run("client is atomic", func(t *testing.T) {
				ref := ask(t)
				var waits []byte
				if err := c.db.QueryRow(ctx, `SELECT waits FROM loom_loop_due WHERE aggregate_id=$1`, ref.ID).Scan(&waits); err != nil {
					t.Fatal(err)
				}
				// the wait cannot be ended, so the approval must stay open
				if _, err := c.db.Exec(ctx, `UPDATE loom_loop_due SET waits='{}' WHERE aggregate_id=$1`, ref.ID); err != nil {
					t.Fatal(err)
				}
				if err := withdraw(ref); err == nil {
					t.Fatal("withdrawn without ending the wait")
				}
				if _, err := c.db.Exec(ctx, `UPDATE loom_loop_due SET waits=$2 WHERE aggregate_id=$1`, ref.ID, waits); err != nil {
					t.Fatal(err)
				}
				stands(t, ref, ApprovalOpen, "", "")
			})

			t.Run("look", func(t *testing.T) {
				ref := ask(t)
				look(t, ref, func(ctx context.Context) error {
					if WithdrawApproval(ctx, "ship", "") == nil || WithdrawApproval(ctx, "other", "superseded") == nil {
						t.Error("withdrew for no reason, or what nobody asked for")
					}
					return WithdrawApproval(ctx, "ship", "superseded")
				})
				stands(t, ref, ApprovalWithdrawn, ApprovalByLook, "superseded")
				if err := answer(ref); err == nil {
					t.Error("a late answer was taken")
				}
				stands(t, ref, ApprovalWithdrawn, ApprovalByLook, "superseded")
				if err := WithdrawApproval(ctx, "ship", "superseded"); err == nil {
					t.Error("withdrew outside a look")
				}
			})

			t.Run("look that is done", func(t *testing.T) {
				ref := ask(t)
				look(t, ref, func(ctx context.Context) error {
					LookDone(ctx)
					return WithdrawApproval(ctx, "ship", "superseded")
				})
				stands(t, ref, ApprovalWithdrawn, ApprovalByLook, "superseded")
				if d, ok := w04Due(t, c, ref); ok {
					t.Errorf("the loop goes on: %+v", d)
				}
			})

			t.Run("look says both", func(t *testing.T) {
				ref := ask(t)
				look(t, ref, func(ctx context.Context) error {
					return errors.Join(WithdrawApproval(ctx, "ship", "superseded"), AskApproval(ctx, approval))
				})
				stands(t, ref, ApprovalOpen, "", "")
				look(t, ref, func(ctx context.Context) error {
					return errors.Join(AskApproval(ctx, approval), WithdrawApproval(ctx, "ship", "superseded"))
				})
				stands(t, ref, ApprovalWithdrawn, ApprovalByLook, "superseded")
			})

			t.Run("look that withdraws nothing", func(t *testing.T) {
				ref := ask(t)
				look(t, ref, func(ctx context.Context) error {
					return errors.Join(WithdrawApproval(ctx, "ship", "superseded"), errors.New("kiln is cold"))
				})
				stands(t, ref, ApprovalOpen, "", "")

				ref = ask(t)
				look(t, ref, func(ctx context.Context) error {
					// another runner takes the claim
					if _, err := c.db.Exec(ctx, `UPDATE loom_loop_due SET leased_until=$2 WHERE aggregate_id=$1`, ref.ID, time.Now().Add(time.Hour)); err != nil {
						t.Fatal(err)
					}
					return WithdrawApproval(ctx, "ship", "superseded")
				})
				stands(t, ref, ApprovalOpen, "", "")
			})

			t.Run("answer during the look", func(t *testing.T) {
				ref := ask(t)
				look(t, ref, func(ctx context.Context) error {
					LookDone(ctx)
					if err := WithdrawApproval(ctx, "ship", "superseded"); err != nil {
						return err
					}
					return answer(ref)
				})
				stands(t, ref, ApprovalApproved, "reviewer", "tested")
				if d, ok := w04Due(t, c, ref); !ok || !d.EventPending {
					t.Errorf("the loop is not told of the answer: %+v", d)
				}
			})

			t.Run("same request again during the look", func(t *testing.T) {
				ref := ask(t)
				look(t, ref, func(ctx context.Context) error {
					LookDone(ctx)
					if err := WithdrawApproval(ctx, "ship", "superseded"); err != nil {
						return err
					}
					return c.AskApproval(context.WithoutCancel(ctx), ref.Aggregate, ref.Namespace, ref.ID, approval)
				})
				stands(t, ref, ApprovalOpen, "", "")
			})

			t.Run("race", func(t *testing.T) {
				for range 25 {
					ref := ask(t)
					start, answered, withdrawn := make(chan struct{}), make(chan error, 1), make(chan error, 1)
					go func() { <-start; answered <- answer(ref) }()
					go func() { <-start; withdrawn <- withdraw(ref) }()
					close(start)
					a, w := <-answered, <-withdrawn
					switch {
					case a == nil && w != nil && strings.Contains(w.Error(), "approved already"):
						stands(t, ref, ApprovalApproved, "reviewer", "tested")
					case w == nil && a != nil && strings.Contains(a.Error(), "withdrawn already"):
						stands(t, ref, ApprovalWithdrawn, "operator", "superseded")
					default:
						t.Fatalf("answer: %v; withdrawal: %v; want one to succeed", a, w)
					}
				}
			})
		})
	}
}
