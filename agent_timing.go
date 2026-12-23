package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// AgentTimeouts adds limits to the declared agent deadline. Overall is
// required. Zero disables any other limit. Queue starts at the ask, and
// Run, Heartbeat and Progress start at the first recorded worker start.
// The first ask of an operation fixes these limits for its retries. The
// next ask after a successful finish starts a new operation.
type AgentTimeouts struct {
	Queue     time.Duration `json:"queue,omitempty"`
	Run       time.Duration `json:"run,omitempty"`
	Heartbeat time.Duration `json:"heartbeat,omitempty"`
	Progress  time.Duration `json:"progress,omitempty"`
	Overall   time.Duration `json:"overall"`
}

func (t *AgentTimeouts) validate() error {
	if t == nil {
		return nil
	}
	if t.Overall <= 0 {
		return errors.New("agent timeouts require a positive overall limit")
	}
	for _, d := range []time.Duration{t.Queue, t.Run, t.Heartbeat, t.Progress, t.Overall} {
		if d != 0 && d < time.Microsecond {
			return errors.New("agent limits must be zero or at least one microsecond")
		}
	}
	return nil
}

// AgentLimit identifies the clock behind an agent request's deadline.
type AgentLimit string

const (
	AgentQueueLimit     AgentLimit = "queue_timeout"
	AgentRunLimit       AgentLimit = "attempt_timeout"
	AgentHeartbeatLimit AgentLimit = "heartbeat_timeout"
	AgentProgressLimit  AgentLimit = "progress_timeout"
	AgentOverallLimit   AgentLimit = "overall_timeout"
	AgentDeclaredLimit  AgentLimit = "declared_deadline"
	// Deprecated: timed requests now report AgentDeclaredLimit for the
	// deadline in the agent declaration.
	AgentFinalizationLimit AgentLimit = "finalization_timeout"
)

func normalizeAgentLimit(limit AgentLimit) AgentLimit {
	if limit == AgentFinalizationLimit {
		return AgentDeclaredLimit
	}
	return limit
}

// AgentTiming records the active limit, or the limit that fired on an
// expired attempt. Timestamps are recorded using the store clock.
type AgentTiming struct {
	OverallDeadline time.Time `json:"overall_deadline"`
	// AnswerDeadline is the per-attempt deadline from the agent declaration.
	AnswerDeadline time.Time  `json:"answer_deadline"`
	Limit          AgentLimit `json:"limit"`
	StartedAt      *time.Time `json:"started_at,omitempty"`
	LastHeartbeat  *time.Time `json:"last_heartbeat,omitempty"`
	LastProgress   *time.Time `json:"last_progress,omitempty"`
	// RemoteEnded records terminal provider evidence from a late hook.
	// It permits a retry within the remaining budget, retaining the timeout.
	RemoteEnded bool `json:"remote_ended,omitempty"`

	HeartbeatSequence int64 `json:"heartbeat_sequence,omitempty"`
	ProgressSequence  int64 `json:"progress_sequence,omitempty"`
}

// AgentElapsed contains the durations for a timed request. The running
// measurements are nil until a worker start is recorded.
type AgentElapsed struct {
	QueueAge         time.Duration
	AttemptRuntime   *time.Duration
	HeartbeatSilence *time.Duration
	ProgressSilence  *time.Duration
}

// ElapsedAt measures a timed request as of the supplied time, the recorded
// end for a finished or failed attempt, or the deadline for an expired attempt.
// Queue age stops at first start. It returns nil for a legacy request.
func (r AgentRecord) ElapsedAt(at time.Time) *AgentElapsed {
	t := r.Timing
	if t == nil {
		return nil
	}
	if r.Status == AgentExpired {
		at = r.Deadline
	} else if r.EndedAt != nil {
		at = *r.EndedAt
	}
	elapsed := &AgentElapsed{QueueAge: max(0, at.Sub(r.AskedAt))}
	if t.StartedAt != nil {
		elapsed.QueueAge = max(0, t.StartedAt.Sub(r.AskedAt))
		runtime := max(0, at.Sub(*t.StartedAt))
		heartbeat := max(0, at.Sub(agentTimeFrom(t.LastHeartbeat, *t.StartedAt)))
		progress := max(0, at.Sub(agentTimeFrom(t.LastProgress, *t.StartedAt)))
		elapsed.AttemptRuntime, elapsed.HeartbeatSilence, elapsed.ProgressSilence = &runtime, &heartbeat, &progress
	}
	return elapsed
}

func agentTimeFrom(value *time.Time, fallback time.Time) time.Time {
	if value != nil {
		return *value
	}
	return fallback
}

func (r *AgentRecord) setAgentDeadline() {
	t, limits := r.Timing, r.Ask.Timeouts
	r.Deadline, t.Limit = t.OverallDeadline, AgentOverallLimit
	consider := func(base time.Time, span time.Duration, limit AgentLimit) {
		if due := base.Add(span).Truncate(time.Microsecond); span > 0 && due.Before(r.Deadline) {
			r.Deadline, t.Limit = due, limit
		}
	}
	if t.StartedAt == nil {
		consider(r.AskedAt, limits.Queue, AgentQueueLimit)
	} else {
		consider(*t.StartedAt, limits.Run, AgentRunLimit)
		consider(agentTimeFrom(t.LastHeartbeat, *t.StartedAt), limits.Heartbeat, AgentHeartbeatLimit)
		consider(agentTimeFrom(t.LastProgress, *t.StartedAt), limits.Progress, AgentProgressLimit)
	}
	if t.AnswerDeadline.Before(r.Deadline) {
		r.Deadline, t.Limit = t.AnswerDeadline, AgentDeclaredLimit
	}
}

func (r AgentRecord) timeoutFailure(limit AgentLimit) *WorkflowFailure {
	limit = normalizeAgentLimit(limit)
	f := &WorkflowFailure{Class: FailureInfrastructure, Code: string(limit), Owner: AgentOwner}
	switch limit {
	case AgentQueueLimit:
		f.Remedy = "no worker start was recorded before the queue limit. Check provider acceptance and eligible workers"
		switch {
		case r.OfferUncertain:
			f.Class = FailureDependency
		case r.OfferFailure != nil:
			f.Class = r.OfferFailure.Class
		case r.JobID != "":
			f.Class = FailureCapacity
		}
	case AgentRunLimit:
		f.Remedy = "the attempt exceeded its runtime limit. Check the provider for termination"
	case AgentHeartbeatLimit:
		f.Remedy = "no heartbeat was recorded within the silence limit. Check worker liveness"
	case AgentProgressLimit:
		f.Remedy = "no product progress was recorded within the silence limit. Inspect the stalled step"
	case AgentOverallLimit:
		f.Remedy = "the operation exhausted its overall time budget. Review the operation"
	case AgentDeclaredLimit:
		f.Remedy = "the attempt reached its declared agent deadline without a terminal answer. Review the deadline in the agent declaration"
	default:
		f.Remedy = "check the provider for completion and recover finalization"
	}
	return f
}

// A finish with valid, non-null JSON closes the operation. The product
// decides whether to accept the result's content.
func (r AgentRecord) continuesAgentTiming() bool {
	return r.Timing != nil && (r.Status != AgentFinished || r.Failure() != nil)
}

func (r AgentRecord) retryTimingFailure(at time.Time) *WorkflowFailure {
	if !r.continuesAgentTiming() {
		return nil
	}
	if !at.Before(r.Timing.OverallDeadline) {
		return r.timeoutFailure(AgentOverallLimit)
	}
	if r.Status == AgentExpired && !r.Timing.RemoteEnded && (r.JobID != "" || r.OfferUncertain) {
		return &WorkflowFailure{Class: FailureDependency, Code: "agent_termination_unconfirmed", Owner: AgentOwner,
			Remedy: "obtain the original job's terminal provider evidence before retrying"}
	}
	return nil
}

func (c *Client) startAgentTiming(ctx context.Context, tx Tx, a *agentAsked, prior AgentRecord, start, answerBy time.Time) (time.Time, []byte, error) {
	timing := &AgentTiming{AnswerDeadline: answerBy.Truncate(time.Microsecond)}
	if !prior.continuesAgentTiming() {
		timing.OverallDeadline = start.Add(a.ask.Timeouts.Overall).Truncate(time.Microsecond)
	} else {
		locked, err := scanAgent(tx.QueryRow(ctx, `SELECT `+agentColumns+` FROM loom_agents
			WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND name=$5 AND attempt=$6 FOR UPDATE`,
			c.reg.Service, prior.Aggregate, prior.Namespace, prior.ID, a.def.Name, prior.Attempt))
		if err != nil {
			return time.Time{}, nil, err
		}
		if locked == nil || locked.Timing == nil {
			return time.Time{}, nil, errLoopClaimLost
		}
		prior = *locked
		timing.OverallDeadline, a.ask.Timeouts = prior.Timing.OverallDeadline, prior.Ask.Timeouts
	}
	at, err := c.agentClock(ctx, tx)
	if err != nil {
		return time.Time{}, nil, err
	}
	if failure := prior.retryTimingFailure(at); failure != nil {
		return time.Time{}, nil, failure
	}
	r := AgentRecord{Ask: a.ask, AskedAt: start, Timing: timing}
	if !at.Before(timing.OverallDeadline) {
		return time.Time{}, nil, r.timeoutFailure(AgentOverallLimit)
	}
	r.setAgentDeadline()
	raw, err := json.Marshal(timing)
	return r.Deadline, raw, err
}

func (c *Client) agentClock(ctx context.Context, q querier) (time.Time, error) {
	if c.pool == nil {
		return sqliteNow(ctx, q)
	}
	var at time.Time
	err := q.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&at)
	return at.UTC(), err
}

// AgentObservationKind identifies what a trusted caller observed. A
// heartbeat can indicate a lease renewal. Only progress resets the
// meaningful-progress clock.
type AgentObservationKind string

const (
	AgentStarted   AgentObservationKind = "started"
	AgentHeartbeat AgentObservationKind = "heartbeat"
	AgentProgress  AgentObservationKind = "progress"
)

// AgentObservation addresses an exact attempt and provider job. Heartbeat
// and progress each use their own increasing, positive sequence. Repeated
// or older sequences cannot extend a deadline. Start needs no sequence.
type AgentObservation struct {
	Attempt  int
	JobID    string
	Kind     AgentObservationKind
	Sequence int64
}

// ObserveAgent records a product-authenticated observation for a timed
// attempt. The caller must authorize the service, namespace, target and
// job. It reports false for stale, duplicate, legacy or expired attempts,
// and for heartbeat or progress received before start.
func (c *Client) ObserveAgent(ctx context.Context, aggregate, namespace string, id uuid.UUID, name string, observation AgentObservation) (bool, error) {
	if observation.Attempt < 1 || observation.JobID == "" {
		return false, errors.New("loom: an agent observation requires an attempt and job ID")
	}
	switch observation.Kind {
	case AgentStarted:
	case AgentHeartbeat, AgentProgress:
		if observation.Sequence < 1 {
			return false, errors.New("loom: heartbeat and progress require a positive sequence")
		}
	default:
		return false, fmt.Errorf("loom: unknown agent observation %q", observation.Kind)
	}
	return c.observeAgent(ctx, agentRef{Service: c.reg.Service, Aggregate: aggregate, Namespace: namespace, ID: id, Agent: name, Attempt: observation.Attempt}, observation, false)
}

func (c *Client) observeAgent(ctx context.Context, ref agentRef, observation AgentObservation, signedStart bool) (bool, error) {
	if observation.JobID == "" {
		return false, nil
	}
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	args := []any{c.reg.Service, ref.Aggregate, ref.Namespace, ref.ID, ref.Agent, ref.Attempt}
	r, err := scanAgent(tx.QueryRow(ctx, `SELECT `+agentColumns+` FROM loom_agents
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND name=$5 AND attempt=$6
		  AND timing IS NOT NULL AND status='requested' FOR UPDATE`, args...))
	if err != nil || r == nil || r.Timing == nil || (r.JobID != observation.JobID && !(signedStart && r.JobID == "")) {
		return false, err
	}
	at, err := c.agentClock(ctx, tx)
	if err != nil || !at.Before(r.Deadline) {
		return false, err
	}
	t := r.Timing
	if observation.Kind == AgentStarted {
		if t.StartedAt != nil {
			return false, nil
		}
		if at.Before(r.AskedAt) {
			at = r.AskedAt
		}
		t.StartedAt = &at
	} else {
		if t.StartedAt == nil {
			return false, nil
		}
		last, seq := &t.LastHeartbeat, &t.HeartbeatSequence
		if observation.Kind == AgentProgress {
			last, seq = &t.LastProgress, &t.ProgressSequence
		}
		if observation.Sequence <= *seq {
			return false, nil
		}
		if previous := agentTimeFrom(*last, *t.StartedAt); at.Before(previous) {
			at = previous
		}
		*last, *seq = &at, observation.Sequence
	}
	oldDeadline := r.Deadline
	r.setAgentDeadline()
	raw, err := json.Marshal(t)
	if err != nil {
		return false, err
	}
	if _, err := tx.Exec(ctx, `UPDATE loom_agents SET timing=$7, deadline=$8, job_id=$9,
		   offer_uncertain=false, offer_failure=NULL, offer_retry_at=NULL
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND name=$5 AND attempt=$6`,
		append(args, raw, r.Deadline, observation.JobID)...); err != nil {
		return false, err
	}
	if !r.Deadline.Equal(oldDeadline) {
		replaced := false
		if err := c.changeWaitsTx(ctx, tx, ref.Aggregate, ref.Namespace, ref.ID, false, func(s LoopState) (LoopState, bool) {
			for i := range s.Waits {
				if s.Waits[i].Name == AgentWait(ref.Agent) {
					s.Waits[i].Deadline = r.Deadline
					replaced = true
				}
			}
			return s, false
		}); err != nil {
			return false, err
		}
		if !replaced {
			return false, ErrWorkflowInactive
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	return true, nil
}

// recordLateAgentEnd runs under the request lock held by settleAgent.
func (c *Client) recordLateAgentEnd(ctx context.Context, tx Tx, ref agentRef, args []any, jobID string, raw []byte) error {
	var timing AgentTiming
	if err := json.Unmarshal(raw, &timing); err != nil || timing.RemoteEnded {
		return err
	}
	timing.RemoteEnded = true
	raw, err := json.Marshal(timing)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE loom_agents SET timing=$7, job_id=$8,
		   offer_uncertain=false, offer_failure=NULL, offer_retry_at=NULL
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND name=$5 AND attempt=$6`,
		append(args, raw, jobID)...); err != nil {
		return err
	}
	if err := c.noteLoopAnswer(ctx, tx, ref.Aggregate, ref.Namespace, ref.ID); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
