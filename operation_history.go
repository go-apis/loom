package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// ErrOperationHistoryGap means a run advanced past its recorded history or
// replay encountered a missing revision after the latest baseline.
var ErrOperationHistoryGap = errors.New("loom: operation history has a revision gap")

// Each changed run revision records only the children changed by that write.
// Close, Joined and Hold are what they are at the revision, changed or not.
// A row without recorded_at is a snapshot at a revision that lacked history.
type operationHistoryDelta struct {
	Dispatch *OperationDispatch               `json:"dispatch,omitempty"`
	Close    *OperationClose                  `json:"close,omitempty"`
	Joined   bool                             `json:"joined,omitempty"`
	Children []OperationChildRun              `json:"children,omitempty"`
	Evidence []string                         `json:"evidence,omitempty"`
	Controls map[string]OperationChildControl `json:"controls,omitempty"`
	Hold     *OperationHold                   `json:"hold,omitempty"`
	// Policy is set on the revision of a policy migration only.
	Policy *operationPolicyChange `json:"policy,omitempty"`
}

type operationPolicyChange struct {
	From string `json:"from"`
	To   string `json:"to"`
}

// An empty value clears a control in the replayed run.
func (d *operationHistoryDelta) setControl(id string, control OperationChildControl) {
	if d.Controls == nil {
		d.Controls = make(map[string]OperationChildControl)
	}
	d.Controls[id] = control
}

const insertOperationHistoryBaseline = `INSERT INTO loom_operation_history
	(service, aggregate_type, namespace, aggregate_id, operation_id, revision, delta)
	SELECT r.service, r.aggregate_type, r.namespace, r.aggregate_id, r.operation_id, r.revision, r.state
	FROM loom_operation_runs r WHERE r.service=$1`

// An older writer can advance a run even after history recording has started.
// Baseline its current revision while retaining the earlier history rows.
const skipRecordedOperationRevision = ` AND NOT EXISTS (
		SELECT 1 FROM loom_operation_history h WHERE h.service=r.service AND h.aggregate_type=r.aggregate_type
		AND h.namespace=r.namespace AND h.aggregate_id=r.aggregate_id AND h.operation_id=r.operation_id
		AND h.revision>=r.revision)
	ON CONFLICT (service, aggregate_type, namespace, aggregate_id, operation_id, revision) DO NOTHING`

func (c *Client) migrateOperationHistory(ctx context.Context) error {
	_, err := c.db.Exec(ctx, insertOperationHistoryBaseline+skipRecordedOperationRevision, c.reg.Service)
	return err
}

type operationHistory struct {
	run      OperationControlledRun
	revision int64
	complete bool
	timing   OperationWallTime
	children map[string]*operationChildHistory
}

type operationChildHistory struct {
	index    int
	timing   OperationWallTime
	progress time.Time
	attempts []OperationAttemptView
}

func (c *Client) readOperationHistory(ctx context.Context, parent ChildRef, id string, through int64) (operationHistory, error) {
	return c.replayOperationHistory(ctx, parent, id, through, nil)
}

// replayOperationHistory calls each, unless it is nil, after every revision.
// The rows are still open then, so it must not read the store.
func (c *Client) replayOperationHistory(ctx context.Context, parent ChildRef, id string, through int64, each func(h *operationHistory, at time.Time)) (operationHistory, error) {
	const scope = `service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND operation_id=$5`
	// A baseline is independently replayable. Pick it within the same
	// statement and revision fence so a concurrent recovery can't move the
	// starting point past the selected run revision.
	rows, err := c.db.Query(ctx, `SELECT revision, recorded_at, delta FROM loom_operation_history
		WHERE `+scope+` AND revision<=$6 AND revision>=COALESCE((
			SELECT max(revision) FROM loom_operation_history
			WHERE `+scope+` AND revision<=$6 AND recorded_at IS NULL
		), 1) ORDER BY revision`,
		c.reg.Service, parent.Aggregate, parent.Namespace, parent.ID, id, through)
	if err != nil {
		return operationHistory{}, err
	}
	defer rows.Close()
	var history operationHistory
	for rows.Next() {
		var revision int64
		var at *time.Time
		var raw []byte
		if err := rows.Scan(&revision, &at, &raw); err != nil {
			return operationHistory{}, err
		}
		if err := history.apply(revision, at, raw); err != nil {
			return operationHistory{}, fmt.Errorf("loom: operation %q history revision %d: %w", id, revision, err)
		}
		if each != nil && at != nil { // a baseline is no turn
			each(&history, at.UTC())
		}
	}
	return history, rows.Err()
}

func (h *operationHistory) apply(revision int64, at *time.Time, raw []byte) error {
	if h.revision == 0 && at == nil && revision > 0 {
		var baseline OperationControlledRun
		if err := json.Unmarshal(raw, &baseline); err != nil {
			return err
		}
		h.reset(baseline, time.Time{})
		h.revision = revision
		return nil
	}
	if at == nil || revision != h.revision+1 {
		return fmt.Errorf("missing operation history after revision %d: %w", h.revision, ErrOperationHistoryGap)
	}
	var delta operationHistoryDelta
	if err := json.Unmarshal(raw, &delta); err != nil {
		return err
	}
	stamp := at.UTC()
	if h.revision == 0 {
		if delta.Dispatch == nil {
			return fmt.Errorf("missing initial operation dispatch")
		}
		h.reset(OperationControlledRun{OperationRun: OperationRun{Dispatch: *delta.Dispatch, Children: delta.Children}}, stamp)
		h.complete = true
	} else {
		for _, child := range delta.Children {
			prior, ok := h.children[child.ID]
			if !ok {
				return fmt.Errorf("unknown operation child %q", child.ID)
			}
			prior.apply(child, stamp, delta.Evidence)
			h.run.Children[prior.index] = child
		}
	}
	for id, control := range delta.Controls {
		progress, ok := h.children[id]
		if !ok {
			return fmt.Errorf("unknown operation child control %q", id)
		}
		if control == "" {
			delete(h.run.Controls, id)
		} else {
			if h.run.Controls == nil {
				h.run.Controls = make(map[string]OperationChildControl)
			}
			h.run.Controls[id] = control
		}
		progress.progress = stamp
	}
	if delta.Joined && !h.run.Joined {
		h.timing.EndedAt = stamp
	}
	if delta.Policy != nil {
		h.run.PolicyRevision = delta.Policy.To
	}
	h.run.Joined, h.run.Close, h.run.Hold = delta.Joined, delta.Close, delta.Hold
	h.revision = revision
	return nil
}

func (h *operationHistory) reset(run OperationControlledRun, at time.Time) {
	h.run = run
	h.timing.StartedAt = at
	h.children = make(map[string]*operationChildHistory, len(run.Children))
	for i, child := range run.Children {
		progress := &operationChildHistory{index: i}
		progress.apply(child, at, nil)
		h.children[child.ID] = progress
	}
}

func (h *operationChildHistory) apply(child OperationChildRun, at time.Time, evidence []string) {
	h.progress = at
	if child.Status.unfinished() {
		// An operator can put a terminal failure back in the dispatch
		// queue. Reopen the child interval and keep the failed attempt.
		h.timing.EndedAt = time.Time{}
	} else {
		h.timing.EndedAt = at
	}
	if child.Attempt == 0 {
		return
	}
	if len(h.attempts) == 0 || h.attempts[len(h.attempts)-1].Number != child.Attempt {
		attempt := OperationAttemptView{Number: child.Attempt, Status: child.Status, PolicyRevision: child.PolicyRevision}
		if child.Status == OperationRunning {
			attempt.StartedAt = at
			if child.Attempt == 1 {
				h.timing.StartedAt = at
			}
		}
		h.attempts = append(h.attempts, attempt)
	} else if h.attempts[len(h.attempts)-1].Status != OperationRunning {
		// A later child disposition can end a pending retry. Its prior
		// attempt had already ended with the failure that scheduled it.
		return
	}
	if child.Status == OperationRunning {
		return
	}
	attempt := &h.attempts[len(h.attempts)-1]
	attempt.EndedAt, attempt.Status = at, child.Status
	attempt.Reason, attempt.Failure = operationChildReason(child)
	if child.Finish != nil && child.Finish.Failure != nil {
		attempt.Status = OperationFailed
		attempt.Reason = child.Finish.Failure.Code
	}
	attempt.Evidence = evidence
}
