package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// An operation that this build cannot carry on with (ADR 0022). Its policy is
// the product's own, so only the product can say so: OperationAdvance.Supports
// before anything is advanced, or the command builder as a fallback. A policy
// revision that a migration introduced is the one thing that Loom checks
// itself (OperationAdvance.PolicyRevisions). A held
// operation starts, stops, retries, fails, skips and joins nothing. Finishes
// and interventions are still accepted.
//
// The hold is on the run and in each history revision while it stands, as
// the close request is. So a revision without one ends it, also if an older
// Loom, which knows no holds, wrote it.

// UnsupportedOperationChild is the OperationHold.Code of an operation with a
// child that the build cannot run. The other codes are UnreadPolicyRevision, and
// NoWorkflowHandler: no look of the build fits the whole instance, or the plan was
// frozen at another version than the look has.
const UnsupportedOperationChild = "unsupported_child"

// OperationHold is why nothing of an operation is advanced, and who is to act.
// It ends by itself at the first look of a build that reads the policy revision
// and supports every unfinished child, or that carries the instance's version. Deadlines run on meanwhile.
type OperationHold struct {
	Code string `json:"code"`
	// Child is the first child, in plan order, that the build cannot run, and
	// Reason what the product said of it. The other codes name no child.
	Child  string `json:"child,omitempty"`
	Reason string `json:"reason"`
	// Since is when the operation was first held, and Release that of the
	// build that gave this reason (Config.Release).
	Since   time.Time `json:"since"`
	Release int64     `json:"release,omitempty"`
	Owner   string    `json:"owner"`
	// Deadline is the date to act by: the earliest deadline of an unfinished
	// child, or a day after Since if that is sooner. Nothing happens then.
	Deadline time.Time `json:"deadline"`
	// Remedy is what ends the hold.
	Remedy string `json:"remedy"`
}

// OperationPolicy is the product's policy that an operation runs under.
type OperationPolicy struct {
	Revision string
	Policy   json.RawMessage
}

// own is the policy for one call of the product's code, which may write to it.
func (p OperationPolicy) own() OperationPolicy {
	p.Policy = slices.Clone(p.Policy)
	return p
}

type unsupportedChildError struct{ child, reason string }

func (e *unsupportedChildError) Error() string {
	return "loom: this build does not support the operation child: " + e.reason
}

// UnsupportedChild is the answer of OperationAdvance.Supports, or of the command
// builder, for a child that this build cannot run. It holds the operation. The
// reason is for the person who has to act, and shows in the operation's view.
// Give the same reason at each look: another one is another history revision.
func UnsupportedChild(reason string) error {
	reason = strings.ToValidUTF8(reason, "\uFFFD") // as it is read back
	if strings.TrimSpace(reason) == "" {
		reason = "this build cannot run the child"
	}
	return &unsupportedChildError{reason: reason}
}

// unsupportedAt names the child in an UnsupportedChild answer, which may be
// wrapped. Any other error stays as it is.
func unsupportedAt(child string, err error) error {
	var unsupported *unsupportedChildError
	if errors.As(err, &unsupported) {
		return &unsupportedChildError{child: child, reason: unsupported.reason}
	}
	return err
}

// askSupports asks about every unfinished child, in plan order. It answers the
// first that the build does not support as an *unsupportedChildError.
func (o OperationAdvance) askSupports(plan OperationPlan, policy OperationPolicy, run OperationRun) error {
	var first error
	err := o.eachUnsupported(plan, policy, run, func(u *unsupportedChildError) {
		if first == nil {
			first = u
		}
	})
	if err != nil {
		return err
	}
	return first
}

// eachUnsupported asks about every unfinished child, in plan order, and names
// those that the build does not support.
func (o OperationAdvance) eachUnsupported(plan OperationPlan, policy OperationPolicy, run OperationRun, unsupported func(*unsupportedChildError)) error {
	if o.Supports == nil || run.Joined {
		return nil
	}
	i := 0
	for _, group := range plan.Groups {
		for _, child := range group.Children {
			state := run.Children[i]
			i++
			if !state.Status.unfinished() {
				continue
			}
			child.DependsOn = slices.Clone(child.DependsOn)
			err := unsupportedAt(child.ID, o.Supports(policy.own(), child))
			var no *unsupportedChildError
			switch {
			case errors.As(err, &no):
				unsupported(no)
			case err != nil:
				return err
			}
		}
	}
	return nil
}

// setHold holds the run, or keeps the hold it has if that says the same.
func (r *OperationControlledRun) setHold(hold OperationHold) {
	if prior := r.Hold; prior != nil {
		if prior.Code == hold.Code && prior.Child == hold.Child && prior.Reason == hold.Reason {
			return
		}
		hold.Since = prior.Since // it has been held all along
	}
	hold.Since = hold.Since.UTC()
	r.Hold = &hold
	r.dateHold()
}

// dateHold sets a hold's date by the children as they are. Whatever changes a
// child of a held run calls it, so the date needs no write of its own.
func (r *OperationControlledRun) dateHold() {
	if r.Hold == nil {
		return
	}
	hold := *r.Hold // the stored run may share it
	hold.Deadline = hold.Since.Add(LoopParkFor)
	for _, child := range r.Children {
		if child.Status.unfinished() {
			hold.Deadline = earlierOperationTime(hold.Deadline, r.childDeadline(child))
		}
	}
	r.Hold = &hold
}

// changeOpenOperations rewrites the hold of each open operation of an instance
// whose row tx has locked, each as one history revision. set reports whether it
// changed the run.
func (c *Client) changeOpenOperations(ctx context.Context, tx Tx, in loopInstance, set func(*OperationControlledRun) bool) error {
	rows, err := tx.Query(ctx, `SELECT operation_id FROM loom_operation_runs
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND NOT joined ORDER BY operation_id`,
		c.reg.Service, in.aggregate, in.namespace, in.id)
	if err != nil {
		return err
	}
	ids, err := collectRows(rows, func(row ScanRow) (id string, err error) { return id, row.Scan(&id) })
	if err != nil {
		return err
	}
	parent := ChildRef{in.aggregate, in.namespace, in.id}
	for _, id := range ids {
		run, revision, _, err := c.readOperationRun(ctx, tx, parent, id)
		if err != nil {
			return err
		}
		if !set(&run) {
			continue
		}
		raw, err := json.Marshal(run)
		if err != nil {
			return err
		}
		history, err := json.Marshal(run.delta())
		if err != nil {
			return err
		}
		if err := c.updateOperationRun(ctx, tx, parent, operationRunDraft{id: id, revision: revision, raw: raw, history: history}); err != nil {
			return fmt.Errorf("loom: hold of operation %q: %w", id, err)
		}
	}
	return nil
}

// holdOpenOperations shows on each open operation that no look of this build
// fits its instance.
func (c *Client) holdOpenOperations(ctx context.Context, tx Tx, in loopInstance, version int, at time.Time) error {
	return c.changeOpenOperations(ctx, tx, in, func(run *OperationControlledRun) bool {
		prior := run.Hold
		run.setHold(OperationHold{
			Code: NoWorkflowHandler, Since: at, Release: c.release, Owner: LoopParkedOwner,
			Reason: fmt.Sprintf("this build has no look of %s at version %d", in.aggregate, version),
			Remedy: fmt.Sprintf("deploy a build that carries version %d, or migrate the instance", version),
		})
		return run.Hold != prior
	})
}

// releaseOpenOperations ends what holdOpenOperations began. The look that
// follows asks about the children.
func (c *Client) releaseOpenOperations(ctx context.Context, tx Tx, in loopInstance) error {
	return c.changeOpenOperations(ctx, tx, in, func(run *OperationControlledRun) bool {
		if run.Hold == nil || run.Hold.Code != NoWorkflowHandler {
			return false
		}
		run.Hold = nil
		return true
	})
}

// delta begins the history record of a changed run with what every revision
// repeats.
func (r *OperationControlledRun) delta() operationHistoryDelta {
	return operationHistoryDelta{Close: r.Close, Joined: r.Joined, Hold: r.Hold}
}

// changedFrom is the history record of a turn that found the run as before.
func (r *OperationControlledRun) changedFrom(before OperationControlledRun, first bool) operationHistoryDelta {
	change := r.delta()
	if first {
		change.Dispatch, change.Children = &r.Dispatch, r.Children
		return change
	}
	for i, child := range r.Children {
		if child != before.Children[i] {
			change.Children = append(change.Children, child)
		}
	}
	// Advance only clears controls. Record those changes even when the
	// child's execution state stays the same.
	for id := range before.Controls {
		if r.Controls[id] == "" {
			change.setControl(id, "")
		}
	}
	return change
}

// heldWaitTold reports whether an expired wait is that of a held operation, and
// a look was told of its expiry before. It stays expired until the hold ends.
func heldWaitTold(w Wait, looked time.Time) bool {
	return w.Reason != "" && strings.HasPrefix(w.Name, operationWaitPrefix) && !w.Deadline.After(looked)
}
