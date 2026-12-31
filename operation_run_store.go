package loom

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"
	"unicode/utf8"
)

var errOperationRunChanged = errors.New("loom: operation changed during look")

const operationWaitPrefix = "loom.operation:"

// OperationRun reads the committed execution state for the supplied parent
// and operation ID. It remains readable after join and LookDone. The caller
// authorizes the namespace and parent. A plan without a run returns false.
// See OperationRunControl for intervention state and the current version.
func (c *Client) OperationRun(ctx context.Context, parent ChildRef, operationID string) (OperationRun, bool, error) {
	run, found, err := c.OperationRunControl(ctx, parent, operationID)
	return run.OperationRun, found, err
}

// OperationRunControl reads the committed run, its version and its child
// controls from the same snapshot, including after join. The caller authorizes
// access to the parent in its namespace.
func (c *Client) OperationRunControl(ctx context.Context, parent ChildRef, operationID string) (OperationControlledRun, bool, error) {
	run, revision, _, err := c.readOperationRun(ctx, c.db, parent, operationID)
	run.Version = revision
	return run, revision != 0, err
}

// LoadOperationRun reads a committed run for the current look's instance.
func LoadOperationRun(ctx context.Context, operationID string) (OperationRun, bool, error) {
	c, ok := ctx.Value(readerKey{}).(*Client)
	_, looking := ctx.Value(lookSaidKey{}).(*lookSaid)
	if !ok || !looking {
		return OperationRun{}, false, errors.New("loom: LoadOperationRun needs a runtime look context")
	}
	l := LookingAt(ctx)
	return c.OperationRun(ctx, ChildRef{l.Aggregate, l.Namespace, l.ID}, operationID)
}

// FinishOperationChild accepts the first valid finish for the addressed
// child attempt and durably wakes the parent in the same transaction. A valid
// replay of an already accepted attempt returns false with no error, even
// after retry or parent closure. Only a running attempt before its effective
// deadline can accept a new finish, including when dispatch is paused or the
// operation is held. The caller authenticates the source and authorizes the parent and attempt.
// Report a failure or skip only after establishing that the attempt has ended,
// including when retrying a provider operation.
func (c *Client) FinishOperationChild(ctx context.Context, parent ChildRef, operationID, childID string, attempt int, finish OperationFinish) (bool, error) {
	return c.FinishOperationChildWithEvidence(ctx, parent, operationID, childID, attempt, finish, nil)
}

// FinishOperationChildWithEvidence has the same acceptance and authorization
// rules as FinishOperationChild. It records opaque evidence references with
// the accepted attempt. References must be non-blank UTF-8 strings without NUL.
// Loom stores and displays them without resolving or verifying their content.
func (c *Client) FinishOperationChildWithEvidence(ctx context.Context, parent ChildRef, operationID, childID string, attempt int, finish OperationFinish, refs []string) (bool, error) {
	ctx, leave, err := c.enter(ctx, "finish operation child")
	if err != nil {
		return false, err
	}
	defer leave()
	if attempt < 1 || !operationPlanKey(operationID) || !operationPlanKey(childID) {
		return false, errors.New("loom: operation finish needs operation and child IDs and a positive attempt")
	}
	if err := finish.validate(); err != nil {
		return false, err
	}
	for _, ref := range refs {
		if !operationPlanKey(ref) {
			return false, errors.New("loom: invalid operation evidence reference")
		}
	}
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)

	active, err := c.lockOperationParent(ctx, tx, parent)
	if err != nil {
		return false, err
	}
	run, revision, _, err := c.readOperationRun(ctx, tx, parent, operationID)
	if err != nil {
		return false, err
	}
	i := slices.IndexFunc(run.Children, func(child OperationChildRun) bool { return child.ID == childID })
	if i < 0 {
		return false, ErrOperationAttemptInactive
	}
	child := &run.Children[i]
	if attempt < child.Attempt || (attempt == child.Attempt && child.Finish != nil) {
		return false, nil // advancing an attempt required its accepted finish
	}
	if !active || child.Status != OperationRunning || child.Attempt != attempt {
		return false, ErrOperationAttemptInactive
	}
	if ready, err := operationBefore(ctx, tx, run.childDeadline(*child)); err != nil {
		return false, err
	} else if !ready {
		return false, ErrOperationAttemptInactive
	}

	child.Finish = &finish
	switch {
	case finish.SkipReason != "":
		child.Status = OperationSkipped
	case finish.Failure != nil:
		child.Status = OperationFailed
		retryAt := finish.Failure.RetryAt
		if run.Close == nil && child.Attempt < run.Dispatch.MaxAttempts && !retryAt.IsZero() && retryAt.Before(child.Deadline) {
			child.Status = OperationRetryWait
		}
	default:
		child.Status = OperationSucceeded
	}
	run.dateHold()
	change := run.delta()
	change.Children, change.Evidence = []OperationChildRun{*child}, refs
	if child.Status != OperationRetryWait && run.Controls[child.ID] != "" {
		delete(run.Controls, child.ID)
		change.setControl(child.ID, "")
	}
	raw, err := json.Marshal(run)
	if err != nil {
		return false, err
	}
	history, err := json.Marshal(change)
	if err != nil {
		return false, err
	}
	if err := c.updateOperationRun(ctx, tx, parent, operationRunDraft{id: operationID, revision: revision, raw: raw, history: history, joined: run.Joined}); err != nil {
		return false, err
	}
	if err := c.wakeLoop(ctx, tx, parent.Aggregate, parent.Namespace, parent.ID); err != nil {
		return false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	return true, nil
}

// Serialize external operation updates with turn settlement and LookDone.
// SQLite's write transactions serialize these updates before the read.
func (c *Client) lockOperationParent(ctx context.Context, tx querier, parent ChildRef) (bool, error) {
	var one int
	err := tx.QueryRow(ctx, `SELECT 1 FROM loom_loop_due
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 FOR UPDATE`,
		c.reg.Service, parent.Aggregate, parent.Namespace, parent.ID).Scan(&one)
	if errors.Is(err, ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

func (f OperationFinish) validate() error {
	switch {
	case f.SkipReason != "":
		if len(f.Result) == 0 && f.Failure == nil && operationPlanKey(f.SkipReason) {
			return nil
		}
	case f.Failure == nil && utf8.Valid(f.Result) && json.Valid(f.Result) && !bytes.Equal(bytes.TrimSpace(f.Result), []byte("null")):
		return nil
	case f.Failure != nil && len(f.Result) == 0 && operationPlanKey(f.Failure.Code) && operationPlanKey(f.Failure.Remedy):
		switch f.Failure.Class {
		case FailureWork, FailureInfrastructure, FailureCapacity, FailureDependency, FailurePermission, FailureCancellation, FailureInvalidResult:
			return nil
		}
	}
	return errors.New("loom: operation finish needs exactly one non-null JSON result, classified failure with code and remedy, or skip reason")
}

func (c *Client) readOperationRun(ctx context.Context, q querier, parent ChildRef, id string) (OperationControlledRun, int64, []byte, error) {
	var raw []byte
	var revision int64
	var policy string
	err := q.QueryRow(ctx, `SELECT revision, state, COALESCE(policy_revision, '') FROM loom_operation_runs
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND operation_id=$5`,
		c.reg.Service, parent.Aggregate, parent.Namespace, parent.ID, id).Scan(&revision, &raw, &policy)
	if errors.Is(err, ErrNoRows) {
		return OperationControlledRun{}, 0, nil, nil
	}
	if err != nil {
		return OperationControlledRun{}, 0, nil, err
	}
	var run OperationControlledRun
	if err := json.Unmarshal(raw, &run); err != nil {
		return OperationControlledRun{}, 0, nil, fmt.Errorf("loom: decode operation run: %w", err)
	}
	run.PolicyRevision = policy // an older Loom drops it from the state
	return run, revision, raw, nil
}

func operationBefore(ctx context.Context, q querier, deadline time.Time) (bool, error) {
	var before bool
	err := q.QueryRow(ctx, `SELECT clock_timestamp() < $1::timestamptz`, deadline).Scan(&before)
	return before, err
}

// Called after locking the parent loop row. The revision fences decisions
// read by the look before an external write. On mismatch all commands and
// waits roll back, and the runner releases the still-due claim.
func (c *Client) updateOperationRun(ctx context.Context, tx Tx, parent ChildRef, draft operationRunDraft) error {
	if !draft.startBy.IsZero() {
		if before, err := operationBefore(ctx, tx, draft.startBy); err != nil {
			return err
		} else if !before {
			return errOperationRunChanged
		}
	}
	args := []any{c.reg.Service, parent.Aggregate, parent.Namespace, parent.ID, draft.id}
	var tag CommandTag
	var err error
	switch {
	case draft.revision == 0:
		tag, err = tx.Exec(ctx, `INSERT INTO loom_operation_runs
			(service, aggregate_type, namespace, aggregate_id, operation_id, revision, joined, state)
			VALUES ($1,$2,$3,$4,$5,1,$6,$7)
			ON CONFLICT (service, aggregate_type, namespace, aggregate_id, operation_id) DO NOTHING`,
			append(args, draft.joined, draft.raw)...)
	case draft.raw == nil:
		var one int
		err := tx.QueryRow(ctx, `SELECT 1 FROM loom_operation_runs
			WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND operation_id=$5 AND revision=$6`,
			append(args, draft.revision)...).Scan(&one)
		if errors.Is(err, ErrNoRows) {
			return errOperationRunChanged
		}
		return err
	default:
		// A run written by older code can be ahead of its recorded history.
		// Save its prior snapshot before changing it, in the same transaction.
		// A concurrent Migrate can insert the same baseline.
		if _, err := tx.Exec(ctx, insertOperationHistoryBaseline+`
			AND r.aggregate_type=$2 AND r.namespace=$3 AND r.aggregate_id=$4 AND r.operation_id=$5
			AND r.revision=$6`+skipRecordedOperationRevision, append(args, draft.revision)...); err != nil {
			return err
		}
		tag, err = tx.Exec(ctx, `UPDATE loom_operation_runs SET revision=revision+1, joined=$7, state=$8
			WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND operation_id=$5 AND revision=$6`,
			append(args, draft.revision, draft.joined, draft.raw)...)
	}
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return errOperationRunChanged
	}
	_, err = tx.Exec(ctx, `INSERT INTO loom_operation_history
		(service, aggregate_type, namespace, aggregate_id, operation_id, revision, recorded_at, delta)
		VALUES ($1,$2,$3,$4,$5,$6,clock_timestamp(),$7)`,
		append(args, draft.revision+1, draft.history)...)
	return err
}

func (c *Client) operationRunsPending(ctx context.Context, q querier, parent ChildRef) (bool, error) {
	var active bool
	err := q.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM loom_operation_runs
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND NOT joined)`,
		c.reg.Service, parent.Aggregate, parent.Namespace, parent.ID).Scan(&active)
	return active, err
}
