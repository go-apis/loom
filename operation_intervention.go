package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"
)

// ErrOperationVersionConflict means the run changed since the caller read it.
var ErrOperationVersionConflict = errors.New("loom: operation run version changed")

// ErrOperationInterventionInactive means the addressed run or child cannot
// accept the requested action in its current state.
var ErrOperationInterventionInactive = errors.New("loom: operation child cannot accept intervention")

// OperationControlledRun includes the version and active controls on a
// committed operation run. Controls are keyed by child ID. Hold is set while a
// build that cannot carry on with the operation holds it. PolicyRevision is the
// policy revision in use if a migration changed it (Client.MigrateOperation), or
// empty for that of the frozen plan.
type OperationControlledRun struct {
	OperationRun
	Version  int64                            `json:"version,omitempty"`
	Controls map[string]OperationChildControl `json:"controls,omitempty"`
	Hold     *OperationHold                   `json:"hold,omitempty"`

	PolicyRevision string `json:"policy_revision,omitempty"`
}

// OperationChildControl describes an active dispatch hold or pending stop.
// A child with no control is omitted from the run's Controls map.
type OperationChildControl string

const (
	// OperationChildPaused holds future dispatch while allowing an active
	// attempt to finish or expire.
	OperationChildPaused OperationChildControl = "paused"
	// OperationChildStopPending marks a cancelled attempt whose stop command
	// is still due on the parent loop.
	OperationChildStopPending OperationChildControl = "stop_pending"
)

// OperationInterventionAction identifies an operator action on a planned child.
type OperationInterventionAction string

const (
	// OperationPauseChild holds future dispatch, including retries. An already
	// running attempt keeps its slot and can finish normally.
	OperationPauseChild OperationInterventionAction = "pause"
	// OperationResumeChild clears a pause without changing the retry schedule.
	OperationResumeChild OperationInterventionAction = "resume"
	// OperationCancelChild settles the child and schedules a stop command for
	// any running attempt.
	OperationCancelChild OperationInterventionAction = "cancel"
	// OperationRetryChild queues a failed child whose attempt reported failure.
	// It uses the existing attempt budget and deadline.
	OperationRetryChild OperationInterventionAction = "retry"
)

// OperationIntervention is an authorized request. Actor and Reason are
// recorded as supplied. ExpectedVersion comes from Client.OperationRunControl.
type OperationIntervention struct {
	Action          OperationInterventionAction `json:"action"`
	Actor           string                      `json:"actor"`
	Reason          string                      `json:"reason"`
	ExpectedVersion int64                       `json:"expected_version"`
}

// OperationInterventionRecord captures the accepted action and its effect on
// the child. Version is the new run version and the cursor for audit reads.
// At is the store time at which the action was checked.
type OperationInterventionRecord struct {
	OperationIntervention
	Version int64                      `json:"version"`
	At      time.Time                  `json:"at"`
	Before  OperationInterventionChild `json:"before"`
	After   OperationInterventionChild `json:"after"`
}

// OperationInterventionChild is a child's run state and its active control at
// the time of an intervention.
type OperationInterventionChild struct {
	OperationChildRun
	Control OperationChildControl `json:"control,omitempty"`
}

// InterveneOperationChild changes one child of an open operation before its
// deadline. The version check, change, grouped history, audit entry, and
// parent wake commit together. A changed version must be read and evaluated
// before retrying.
// The caller authenticates the actor and authorizes the action and parent in
// its namespace. This API makes no provider calls.
func (c *Client) InterveneOperationChild(ctx context.Context, parent ChildRef, operationID, childID string, action OperationIntervention) (OperationInterventionRecord, error) {
	ctx, leave, err := c.enter(ctx, "intervene operation child")
	if err != nil {
		return OperationInterventionRecord{}, err
	}
	defer leave()
	var record OperationInterventionRecord
	if !operationPlanKey(operationID) || !operationPlanKey(childID) || !operationPlanKey(action.Actor) ||
		!operationPlanKey(action.Reason) || action.ExpectedVersion < 1 {
		return record, errors.New("loom: operation intervention needs operation and child IDs, actor, reason, and a positive expected version")
	}
	switch action.Action {
	case OperationPauseChild, OperationResumeChild, OperationCancelChild, OperationRetryChild:
	default:
		return record, errors.New("loom: unknown operation intervention action")
	}
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return record, err
	}
	defer tx.Rollback(ctx)

	active, err := c.lockOperationParent(ctx, tx, parent)
	if err != nil {
		return record, err
	}
	run, revision, _, err := c.readOperationRun(ctx, tx, parent, operationID)
	if err != nil {
		return record, err
	}
	i := slices.IndexFunc(run.Children, func(child OperationChildRun) bool { return child.ID == childID })
	if i < 0 {
		return record, ErrOperationInterventionInactive
	}
	if revision != action.ExpectedVersion {
		return record, ErrOperationVersionConflict
	}
	if !active || run.Joined || run.Close != nil {
		return record, ErrOperationInterventionInactive
	}
	var at time.Time
	if c.pool == nil {
		at, err = sqliteNow(ctx, tx)
	} else {
		err = tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&at)
	}
	if err != nil {
		return record, err
	}
	child := run.Children[i]
	before := OperationInterventionChild{OperationChildRun: child, Control: run.Controls[childID]}
	after := before
	// Both stores compare bound deadlines at microsecond precision when
	// accepting a finish. Use the same cutoff for operator actions.
	if !at.Before(child.Deadline.Truncate(time.Microsecond)) || !action.apply(&after, run.Dispatch.MaxAttempts) {
		return record, ErrOperationInterventionInactive
	}
	run.Children[i] = after.OperationChildRun
	if after.Control == "" {
		delete(run.Controls, childID)
	} else {
		if run.Controls == nil {
			run.Controls = make(map[string]OperationChildControl)
		}
		run.Controls[childID] = after.Control
	}

	run.dateHold()
	raw, err := json.Marshal(run)
	if err != nil {
		return record, err
	}
	change := run.delta()
	change.Children = []OperationChildRun{after.OperationChildRun}
	if before.Control != after.Control {
		change.setControl(childID, after.Control)
	}
	history, err := json.Marshal(change)
	if err != nil {
		return record, err
	}
	if err := c.updateOperationRun(ctx, tx, parent, operationRunDraft{
		id: operationID, revision: revision, raw: raw, history: history, joined: run.Joined,
	}); err != nil {
		return record, err
	}
	accepted := OperationInterventionRecord{OperationIntervention: action, Version: revision + 1, At: at.UTC(), Before: before, After: after}
	audit, err := json.Marshal(accepted)
	if err != nil {
		return record, err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO loom_operation_interventions
		(service, aggregate_type, namespace, aggregate_id, operation_id, revision, record)
		VALUES ($1,$2,$3,$4,$5,$6,$7)`,
		c.reg.Service, parent.Aggregate, parent.Namespace, parent.ID, operationID, accepted.Version, audit); err != nil {
		return record, err
	}
	if err := c.wakeLoop(ctx, tx, parent.Aggregate, parent.Namespace, parent.ID); err != nil {
		return record, err
	}
	if err := tx.Commit(ctx); err != nil {
		return record, err
	}
	return accepted, nil
}

func (a OperationIntervention) apply(child *OperationInterventionChild, maxAttempts int) bool {
	switch a.Action {
	case OperationPauseChild:
		if !child.Status.unfinished() || child.Control == OperationChildPaused {
			return false
		}
		child.Control = OperationChildPaused
	case OperationResumeChild:
		if !child.Status.unfinished() || child.Control != OperationChildPaused {
			return false
		}
		child.Control = ""
	case OperationCancelChild:
		if !child.Status.unfinished() {
			return false
		}
		child.Control = ""
		if child.Status == OperationRunning {
			child.Control = OperationChildStopPending
		}
		child.Status, child.Reason = OperationCancelled, "operator_cancel"
	case OperationRetryChild:
		if child.Status != OperationFailed || child.Finish == nil || child.Finish.Failure == nil || child.Attempt >= maxAttempts {
			return false
		}
		child.Status, child.Reason = OperationQueued, ""
	}
	return true
}

// OperationInterventions reads accepted interventions in ascending run version
// order, including after join. Start after version zero and continue after the
// last returned version. Limit must be between 1 and 1000. The caller
// authorizes access to the parent in its namespace.
func (c *Client) OperationInterventions(ctx context.Context, parent ChildRef, operationID string, afterVersion int64, limit int) ([]OperationInterventionRecord, error) {
	if !operationPlanKey(operationID) || afterVersion < 0 || limit < 1 || limit > 1000 {
		return nil, errors.New("loom: reading operation interventions needs an operation ID, nonnegative version and a limit from 1 to 1000")
	}
	rows, err := c.db.Query(ctx, `
		SELECT record FROM loom_operation_interventions
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND operation_id=$5 AND revision>$6
		ORDER BY revision LIMIT $7`,
		c.reg.Service, parent.Aggregate, parent.Namespace, parent.ID, operationID, afterVersion, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var records []OperationInterventionRecord
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		var record OperationInterventionRecord
		if err := json.Unmarshal(raw, &record); err != nil {
			return nil, fmt.Errorf("loom: decode operation intervention: %w", err)
		}
		records = append(records, record)
	}
	return records, rows.Err()
}
