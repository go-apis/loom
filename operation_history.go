package loom

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
)

// Each changed run revision records only the children changed by that write.
// A row without recorded_at is a snapshot from before history recording began.
type operationHistoryDelta struct {
	Dispatch *OperationDispatch  `json:"dispatch,omitempty"`
	Close    *OperationClose     `json:"close,omitempty"`
	Joined   bool                `json:"joined,omitempty"`
	Children []OperationChildRun `json:"children,omitempty"`
	Evidence []string            `json:"evidence,omitempty"`
}

const insertOperationHistoryBaseline = `INSERT INTO loom_operation_history
	(service, aggregate_type, namespace, aggregate_id, operation_id, revision, delta)
	SELECT r.service, r.aggregate_type, r.namespace, r.aggregate_id, r.operation_id, r.revision, r.state
	FROM loom_operation_runs r WHERE r.service=$1`

// Once history has started, a missing revision is a gap rather than a legacy
// baseline. Leave that history untouched so the readers can report the gap.
const skipExistingOperationHistory = ` AND NOT EXISTS (
		SELECT 1 FROM loom_operation_history h WHERE h.service=r.service AND h.aggregate_type=r.aggregate_type
		AND h.namespace=r.namespace AND h.aggregate_id=r.aggregate_id AND h.operation_id=r.operation_id)
	ON CONFLICT (service, aggregate_type, namespace, aggregate_id, operation_id, revision) DO NOTHING`

func (c *Client) migrateOperationHistory(ctx context.Context) error {
	_, err := c.db.Exec(ctx, insertOperationHistoryBaseline+skipExistingOperationHistory, c.reg.Service)
	return err
}

type operationHistory struct {
	run      OperationRun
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
	rows, err := c.db.Query(ctx, `SELECT revision, recorded_at, delta FROM loom_operation_history
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND operation_id=$5
		AND revision<=$6 ORDER BY revision`,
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
	}
	return history, rows.Err()
}

func (h *operationHistory) apply(revision int64, at *time.Time, raw []byte) error {
	if h.revision == 0 && at == nil && revision > 0 {
		var baseline OperationRun
		if err := json.Unmarshal(raw, &baseline); err != nil {
			return err
		}
		h.reset(baseline, time.Time{})
		h.revision = revision
		return nil
	}
	if at == nil || revision != h.revision+1 {
		return fmt.Errorf("missing operation history after revision %d", h.revision)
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
		h.reset(OperationRun{Dispatch: *delta.Dispatch, Children: delta.Children}, stamp)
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
	if delta.Joined && !h.run.Joined {
		h.timing.EndedAt = stamp
	}
	h.run.Joined, h.run.Close = delta.Joined, delta.Close
	h.revision = revision
	return nil
}

func (h *operationHistory) reset(run OperationRun, at time.Time) {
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
	if !child.Status.unfinished() {
		h.timing.EndedAt = at
	}
	if child.Attempt == 0 {
		return
	}
	if len(h.attempts) == 0 || h.attempts[len(h.attempts)-1].Number != child.Attempt {
		attempt := OperationAttemptView{Number: child.Attempt, Status: child.Status}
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
	if child.Status == OperationRetryWait {
		attempt.Status = OperationFailed
	}
	attempt.Reason, attempt.Failure = operationChildReason(child)
	attempt.Evidence = evidence
}
