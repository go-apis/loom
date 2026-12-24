package loom

import (
	"context"
	"fmt"
)

// OperationOutcomeMode controls when a group can pass. In either mode a
// terminal required child that did not succeed blocks the group immediately.
type OperationOutcomeMode string

const (
	// OperationAllRequired passes as soon as every required child succeeds.
	OperationAllRequired OperationOutcomeMode = "all_required"
	// OperationAllSettled also waits for every advisory child to settle.
	OperationAllSettled OperationOutcomeMode = "all_settled"
)

func (m OperationOutcomeMode) waitForAdvisory() (bool, error) {
	switch m {
	case "", OperationAllRequired:
		return false, nil
	case OperationAllSettled:
		return true, nil
	default:
		return false, fmt.Errorf("unknown operation outcome mode %q", m)
	}
}

// OperationVerdict is the state of the frozen plan's execution gates.
type OperationVerdict string

const (
	OperationPending OperationVerdict = "pending"
	OperationPassed  OperationVerdict = "passed"
	OperationBlocked OperationVerdict = "blocked"
)

// OperationGroupOutcome gives a verdict and records whether every child has
// settled for the parent. Settled concerns Loom's dispositions. A provider
// may still be handling a stop request.
type OperationGroupOutcome struct {
	ID      string           `json:"id"`
	Verdict OperationVerdict `json:"verdict"`
	Settled bool             `json:"settled"`
}

// OperationOutcome summarizes a run's frozen groups in plan order.
// The overall verdict is blocked if any group is blocked, passed if every
// group has passed and pending otherwise. A verdict never closes the run.
type OperationOutcome struct {
	Verdict OperationVerdict        `json:"verdict"`
	Groups  []OperationGroupOutcome `json:"groups"`
}

// OperationOutcome reads the verdict of a committed run, including after
// join and LookDone. It returns false if the operation has no run. The
// caller authorizes access to the parent and namespace.
func (c *Client) OperationOutcome(ctx context.Context, parent ChildRef, operationID string) (OperationOutcome, bool, error) {
	run, found, err := c.OperationRun(ctx, parent, operationID)
	if err != nil || !found {
		return OperationOutcome{}, false, err
	}
	// The plan is immutable and is visible by the time the run exists.
	plan, found, err := c.OperationPlan(ctx, parent.Aggregate, parent.Namespace, parent.ID, operationID)
	if err != nil {
		return OperationOutcome{}, false, err
	}
	if !found {
		return OperationOutcome{}, false, fmt.Errorf("%w: %q", ErrOperationNotFrozen, operationID)
	}
	outcome, err := evaluateOperationOutcome(plan, run)
	return outcome, err == nil, err
}

func evaluateOperationOutcome(plan OperationPlan, run OperationRun) (OperationOutcome, error) {
	outcome := OperationOutcome{
		Verdict: OperationPassed,
		Groups:  make([]OperationGroupOutcome, 0, len(plan.Groups)),
	}
	i := 0
	for _, group := range plan.Groups {
		waitForAdvisory, err := group.OutcomeMode.waitForAdvisory()
		if err != nil {
			return OperationOutcome{}, err
		}
		result := OperationGroupOutcome{ID: group.ID, Verdict: OperationPassed, Settled: true}
		for _, child := range group.Children {
			if i == len(run.Children) || run.Children[i].ID != child.ID {
				return OperationOutcome{}, fmt.Errorf("loom: operation %q run is missing planned child %q in plan order", plan.ID, child.ID)
			}
			state := run.Children[i]
			i++
			required := child.Requirement == OperationRequired
			switch {
			case state.Status.unfinished():
				result.Settled = false
				if (required || waitForAdvisory) && result.Verdict == OperationPassed {
					result.Verdict = OperationPending
				}
			case operationChildBlocks(child, state):
				result.Verdict = OperationBlocked
			}
		}
		outcome.Groups = append(outcome.Groups, result)
		if result.Verdict == OperationBlocked || outcome.Verdict == OperationPassed {
			outcome.Verdict = result.Verdict
		}
	}
	if i != len(run.Children) || i == 0 {
		return OperationOutcome{}, fmt.Errorf("loom: operation %q run does not match its frozen children", plan.ID)
	}
	return outcome, nil
}

func operationChildBlocks(child OperationChild, state OperationChildRun) bool {
	return child.Requirement == OperationRequired && !state.Status.unfinished() &&
		(state.Status != OperationSucceeded || state.Finish == nil || len(state.Finish.Result) == 0)
}
