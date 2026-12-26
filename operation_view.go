package loom

import (
	"context"
	"fmt"
	"maps"
	"math"
	"reflect"
	"time"
)

// OperationWallTime gives the observed beginning and end of a Loom lifecycle
// interval. A zero start means the work has not started or predates the
// replayable history.
type OperationWallTime struct {
	StartedAt time.Time `json:"started_at,omitzero"`
	EndedAt   time.Time `json:"ended_at,omitzero"`
}

// ElapsedAt measures the interval through its recorded end, or through at if
// it is open. The boolean is false when the start is unavailable.
func (t OperationWallTime) ElapsedAt(at time.Time) (time.Duration, bool) {
	if t.StartedAt.IsZero() {
		return 0, false
	}
	if !t.EndedAt.IsZero() {
		at = t.EndedAt
	}
	return max(0, at.Sub(t.StartedAt)), true
}

// OperationView combines the frozen headings, committed outcome and recorded
// child progress at a run revision. HistoryComplete is false when replay
// starts at a baseline taken after unrecorded writes. The operation interval
// ends when the join commits and the start is unknown for baselined runs.
// Hold says why nothing of the operation is advanced, if that is so.
// PolicyRevision is the one in use: that of the plan, unless a migration
// changed it (Client.OperationMigrations).
type OperationView struct {
	ID string `json:"id"`
	OperationWallTime
	Revision        int64                `json:"revision"`
	Verdict         OperationVerdict     `json:"verdict"`
	Joined          bool                 `json:"joined"`
	HistoryComplete bool                 `json:"history_complete"`
	Owner           string               `json:"owner"`
	Deadline        time.Time            `json:"deadline"`
	PolicyRevision  string               `json:"policy_revision"`
	Close           *OperationClose      `json:"close,omitempty"`
	Hold            *OperationHold       `json:"hold,omitempty"`
	Groups          []OperationGroupView `json:"groups"`
}

// OperationGroupView preserves plan order. Its elapsed interval spans the
// first child dispatch to the last child disposition, including gaps.
type OperationGroupView struct {
	OperationGroupOutcome
	OperationWallTime
	Heading  string               `json:"heading,omitempty"`
	Children []OperationChildView `json:"children"`
}

// OperationChildView describes the current gate and the recorded attempts.
// A pending child can be queued, running or waiting for retry. Control shows
// a dispatch pause or a pending stop. Blocking means a terminal required gate
// failed. LastProgressAt is the last recorded child state or control change.
type OperationChildView struct {
	OperationChild
	OperationWallTime
	Status         OperationChildStatus   `json:"status"`
	Control        OperationChildControl  `json:"control,omitempty"`
	Attempt        int                    `json:"attempt"`
	Blocking       bool                   `json:"blocking"`
	Reason         string                 `json:"reason,omitempty"`
	WaitingOn      []string               `json:"waiting_on,omitempty"`
	LastProgressAt time.Time              `json:"last_progress_at,omitzero"`
	Failure        *WorkflowFailure       `json:"failure,omitempty"`
	Attempts       []OperationAttemptView `json:"attempts,omitempty"`
}

// OperationAttemptView is the Loom disposition of a dispatched attempt. Its
// interval begins at dispatch and can end before remote termination is known.
// Evidence contains the opaque references submitted with an accepted finish.
// PolicyRevision is the one it began under, or empty for that of the plan.
type OperationAttemptView struct {
	OperationWallTime
	Number   int                  `json:"number"`
	Status   OperationChildStatus `json:"status"`
	Reason   string               `json:"reason,omitempty"`
	Failure  *WorkflowFailure     `json:"failure,omitempty"`
	Evidence []string             `json:"evidence,omitempty"`

	PolicyRevision string `json:"policy_revision,omitempty"`
}

// OperationView reads the grouped view of a committed run, including after
// join and LookDone. A frozen plan without a run returns false. The caller
// authorizes access to the service, namespace and parent. Each read replays
// the operation's history through the committed run revision. A legacy write
// beyond recorded history returns ErrOperationHistoryGap until Migrate or a
// changed write records a baseline.
func (c *Client) OperationView(ctx context.Context, parent ChildRef, operationID string) (OperationView, bool, error) {
	run, revision, _, err := c.readOperationRun(ctx, c.db, parent, operationID)
	if err != nil || revision == 0 {
		return OperationView{}, false, err
	}
	// Completions can add deltas beyond this fence. Migration can baseline
	// the selected revision, which represents the same committed run.
	history, err := c.readOperationHistory(ctx, parent, operationID, revision)
	if err != nil {
		return OperationView{}, false, err
	}
	if history.revision < revision {
		return OperationView{}, false, fmt.Errorf("%w: operation %q recorded through revision %d, run is at %d",
			ErrOperationHistoryGap, operationID, history.revision, revision)
	}
	if !reflect.DeepEqual(history.run.OperationRun, run.OperationRun) || !maps.Equal(history.run.Controls, run.Controls) || !reflect.DeepEqual(history.run.Hold, run.Hold) {
		return OperationView{}, false, fmt.Errorf("loom: operation %q history does not match run revision %d", operationID, revision)
	}
	// A baseline of a state that an older Loom wrote lacks it.
	history.run.PolicyRevision = run.PolicyRevision
	return c.buildOperationView(ctx, parent, operationID, history)
}

// RebuildOperationView reconstructs the grouped view from the frozen plan
// and replays the operation's history from its latest baseline or dispatch
// through the latest recorded revision. It leaves the current run snapshot
// untouched and works without one. The caller authorizes access.
func (c *Client) RebuildOperationView(ctx context.Context, parent ChildRef, operationID string) (OperationView, bool, error) {
	history, err := c.readOperationHistory(ctx, parent, operationID, math.MaxInt64)
	if err != nil || history.revision == 0 {
		return OperationView{}, false, err
	}
	return c.buildOperationView(ctx, parent, operationID, history)
}

func (c *Client) buildOperationView(ctx context.Context, parent ChildRef, id string, history operationHistory) (OperationView, bool, error) {
	plan, found, err := c.OperationPlan(ctx, parent.Aggregate, parent.Namespace, parent.ID, id)
	if err != nil {
		return OperationView{}, false, err
	}
	if !found {
		return OperationView{}, false, fmt.Errorf("%w: %q", ErrOperationNotFrozen, id)
	}
	run := history.run
	outcome, err := evaluateOperationOutcome(plan, run.OperationRun)
	if err != nil {
		return OperationView{}, false, err
	}
	view := OperationView{
		ID: id, OperationWallTime: history.timing, Revision: history.revision, Verdict: outcome.Verdict,
		Joined: run.Joined, HistoryComplete: history.complete, Owner: run.Dispatch.Owner, Deadline: plan.Deadline,
		PolicyRevision: run.policyInUse(plan), Close: run.Close, Hold: run.Hold,
		Groups: make([]OperationGroupView, 0, len(plan.Groups)),
	}
	status := make(map[string]OperationChildStatus, len(run.Children))
	for _, child := range run.Children {
		status[child.ID] = child.Status
	}
	i := 0
	for g, group := range plan.Groups {
		read := OperationGroupView{
			OperationGroupOutcome: outcome.Groups[g], Heading: group.Heading,
			Children: make([]OperationChildView, 0, len(group.Children)),
		}
		var unknownStart, unknownEnd bool
		for _, child := range group.Children {
			state := run.Children[i]
			i++
			progress := history.children[child.ID]
			if progress == nil {
				return OperationView{}, false, fmt.Errorf("loom: operation %q history is missing child %q", id, child.ID)
			}
			item := OperationChildView{
				OperationChild: child, OperationWallTime: progress.timing,
				Status: state.Status, Control: run.Controls[child.ID], Attempt: state.Attempt, Blocking: operationChildBlocks(child, state),
				LastProgressAt: progress.progress, Attempts: progress.attempts,
			}
			item.Reason, item.Failure = operationChildReason(state)
			if state.Status == OperationQueued {
				for _, dep := range child.DependsOn {
					if status[dep] != OperationSucceeded {
						item.WaitingOn = append(item.WaitingOn, dep)
					}
				}
			}
			if !item.StartedAt.IsZero() {
				read.StartedAt = earlierOperationTime(read.StartedAt, item.StartedAt)
			} else if item.Attempt != 0 {
				unknownStart = true
			}
			if item.EndedAt.After(read.EndedAt) {
				read.EndedAt = item.EndedAt
			}
			unknownEnd = unknownEnd || item.EndedAt.IsZero()
			read.Children = append(read.Children, item)
		}
		if unknownStart || (read.Settled && unknownEnd) {
			// A pre-upgrade disposition leaves the group's interval unknown.
			read.StartedAt = time.Time{}
		}
		if !read.Settled || unknownEnd {
			read.EndedAt = time.Time{}
		}
		view.Groups = append(view.Groups, read)
	}
	return view, true, nil
}

func operationChildReason(child OperationChildRun) (string, *WorkflowFailure) {
	var failure *WorkflowFailure
	if child.Finish != nil {
		failure = child.Finish.Failure
	}
	switch {
	case child.Reason != "":
		return child.Reason, failure
	case child.Finish != nil && child.Finish.SkipReason != "":
		return child.Finish.SkipReason, failure
	case failure != nil:
		return failure.Code, failure
	case child.Status == OperationSucceeded && (child.Finish == nil || len(child.Finish.Result) == 0):
		return "missing_result", nil
	case child.Status == OperationFailed, child.Status == OperationSkipped,
		child.Status == OperationCancelled, child.Status == OperationTransferred:
		return string(child.Status), nil
	default:
		return "", nil
	}
}
