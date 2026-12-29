package loom

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"
)

// ErrOperationNotFrozen means the operation has no committed or staged plan.
var ErrOperationNotFrozen = errors.New("loom: operation plan is missing")

// ErrOperationAttemptInactive means the addressed child attempt cannot accept
// a new finish. It may be unstarted, past its deadline, cancelled or transferred.
var ErrOperationAttemptInactive = errors.New("loom: operation child attempt is inactive")

// OperationDispatch sets the per-operation limit on outstanding attempts, the
// total attempt budget per child (including its first attempt), and who owns
// the operation wait. The values are fixed when the run first commits.
type OperationDispatch struct {
	MaxConcurrent int    `json:"max_concurrent"`
	MaxAttempts   int    `json:"max_attempts"`
	Owner         string `json:"owner"`
}

// OperationCloseMode determines the disposition of unfinished children.
type OperationCloseMode string

const (
	// OperationCloseCancel cancels unfinished children and requests a stop
	// for each running attempt.
	OperationCloseCancel OperationCloseMode = "cancel"
	// OperationCloseWait cancels queued children and waits for running
	// attempts until a fixed deadline, then requests a stop.
	OperationCloseWait OperationCloseMode = "wait"
	// OperationCloseTransfer hands unfinished children to a named owner.
	OperationCloseTransfer OperationCloseMode = "transfer"
)

// OperationClose is an optional request to close before natural join. Wait
// requires an absolute Deadline within the plan. Transfer requires an Owner.
// Once committed, the request is reapplied on subsequent turns and cannot
// change.
type OperationClose struct {
	Mode     OperationCloseMode `json:"mode"`
	Deadline time.Time          `json:"deadline,omitzero"`
	Owner    string             `json:"owner,omitempty"`
}

// OperationAdvance configures a look's operation turn. Dispatch is required
// on the first turn. Leave it zero to reuse the stored settings thereafter.
// A nil Close leaves any committed close request in effect.
type OperationAdvance struct {
	Dispatch OperationDispatch
	Close    *OperationClose
	// Supports says whether this build can run a child under the policy in
	// use: nil, or UnsupportedChild(reason). Each turn asks it about every
	// unfinished child before it computes a start, a stop or a deadline, and
	// one unsupported child holds the operation. Any other error fails the
	// turn. Its arguments are copies. Nil supports every child.
	Supports func(policy OperationPolicy, child OperationChild) error
	// PolicyRevisions is the policy revisions that this build reads besides the
	// one a plan was frozen with. An operation that a migration moved to a
	// revision that is not listed is held (UnreadPolicyRevision). Empty: the
	// build reads the frozen revision only.
	PolicyRevisions []string
}

// OperationChildStatus describes the runtime disposition of one planned child.
type OperationChildStatus string

const (
	OperationQueued      OperationChildStatus = "queued"
	OperationRunning     OperationChildStatus = "running"
	OperationRetryWait   OperationChildStatus = "retry_wait"
	OperationSucceeded   OperationChildStatus = "succeeded"
	OperationFailed      OperationChildStatus = "failed"
	OperationSkipped     OperationChildStatus = "skipped"
	OperationCancelled   OperationChildStatus = "cancelled"
	OperationTransferred OperationChildStatus = "transferred"
)

func (s OperationChildStatus) unfinished() bool {
	return s == OperationQueued || s == OperationRunning || s == OperationRetryWait
}

// OperationFinish explicitly reports a terminal attempt. Supply exactly one
// of a non-null JSON result, a classified failure or a non-blank skip reason.
// A skip ends the child immediately. A failure with a RetryAt before the
// child deadline may be retried automatically within the run's attempt budget.
type OperationFinish struct {
	Result     json.RawMessage  `json:"result,omitempty"`
	Failure    *WorkflowFailure `json:"failure,omitempty"`
	SkipReason string           `json:"skip_reason,omitempty"`
}

func (f *OperationFinish) own() *OperationFinish {
	if f = copied(f); f != nil {
		f.Result, f.Failure = slices.Clone(f.Result), copied(f.Failure)
	}
	return f
}

// OperationChildRun is the current state of a planned child. Attempt is zero
// until first dispatched. Finish is the accepted report for the current
// attempt, when present. Reason describes a runtime disposition such as
// deadline, dependency, or parent closure. For holds and pending stops, see
// Client.OperationRunControl. PolicyRevision is the policy revision that the
// current attempt began with, or empty for that of the frozen plan.
type OperationChildRun struct {
	ID       string               `json:"id"`
	Status   OperationChildStatus `json:"status"`
	Deadline time.Time            `json:"deadline"`
	Attempt  int                  `json:"attempt"`
	Finish   *OperationFinish     `json:"finish,omitempty"`
	Reason   string               `json:"reason,omitempty"`

	PolicyRevision string `json:"policy_revision,omitempty"`
}

// OperationRun is the durable execution state of a frozen plan. Joined says
// the parent turn has committed the join. Children are in frozen plan order.
// Read verdicts through Client.OperationOutcome or OperationTurn, and
// grouped progress and attempt history through Client.OperationView.
type OperationRun struct {
	Dispatch OperationDispatch   `json:"dispatch"`
	Close    *OperationClose     `json:"close,omitempty"`
	Joined   bool                `json:"joined"`
	Children []OperationChildRun `json:"children"`
}

// OperationActionKind describes a command the product must construct.
type OperationActionKind string

const (
	OperationStartAttempt OperationActionKind = "start"
	OperationStopAttempt  OperationActionKind = "stop"
	OperationHandOffChild OperationActionKind = "transfer"
)

// OperationAction identifies the child and attempt for a start, stop or
// transfer. Child shows the new attempt for a start and the prior state for
// a stop or transfer. An operator stop identifies the cancelled attempt as
// running. Read OperationInterventions for the snapshots around cancellation.
// Owner is the receiving owner for a transfer. Reason records why a stop or
// transfer was requested.
type OperationAction struct {
	Kind        OperationActionKind
	OperationID string
	Child       OperationChildRun
	Owner       string
	Reason      string
}

// OperationTurn contains the proposed result of AdvanceOperation. Joining is
// true only on the turn that changes Run.Joined to true. Return any parent
// transition commands from that turn's look to commit them with the join.
// Outcome evaluates the proposed child states before the turn settles. Held is
// set if this build cannot run a child of the operation, or does not read the
// policy revision that a migration gave it, or if the plan is at another version
// than the look (NoWorkflowHandler). The turn then changes
// nothing else: Run is as it was stored, and a Close passed to the turn is not
// taken, so pass it again.
type OperationTurn struct {
	Run     OperationRun
	Joining bool
	Outcome OperationOutcome
	Held    *OperationHold
}

type operationRunDraft struct {
	id       string
	revision int64
	raw      []byte
	history  []byte
	joined   bool
	startBy  time.Time
}

// AdvanceOperation proposes dispatch and join decisions from a frozen plan
// in a runtime look. The plan may be staged by the same look. Call once per
// operation ID per turn. Build returns an ordinary Loom command for each
// action. It can run again after a rollback, so it only constructs commands.
// Loom dispatches these before the commands returned by the look, in the
// same fenced transaction as the operation state and wait. The look can
// consult the proposed group outcomes when choosing its parent commands.
// Return errors from AdvanceOperation to fail the turn. An operation with a
// child that this build cannot run is no error: it is held (OperationTurn.Held).
// OperationAdvance.Supports finds that before anything is advanced. Build may
// return UnsupportedChild as well, and then nothing the turn computed is kept.
func AdvanceOperation(ctx context.Context, operationID string, opts OperationAdvance, build func(OperationAction) (Command, error)) (OperationTurn, error) {
	c, ok := ctx.Value(readerKey{}).(*Client)
	said, looking := ctx.Value(lookSaidKey{}).(*lookSaid)
	if !ok || !looking {
		return OperationTurn{}, errors.New("loom: AdvanceOperation needs a runtime look context")
	}
	if slices.ContainsFunc(said.operations, func(d operationRunDraft) bool { return d.id == operationID }) {
		return OperationTurn{}, fmt.Errorf("loom: operation %q already advanced in this turn", operationID)
	}
	plan, at, ok, err := said.operationPlan(ctx, operationID)
	if err != nil {
		return OperationTurn{}, err
	}
	if !ok {
		return OperationTurn{}, fmt.Errorf("%w: %q", ErrOperationNotFrozen, operationID)
	}
	l := LookingAt(ctx)
	parent := ChildRef{l.Aggregate, l.Namespace, l.ID}
	run, revision, prior, err := c.readOperationRun(ctx, c.db, parent, operationID)
	if err != nil {
		return OperationTurn{}, err
	}
	if revision == 0 {
		if opts.Dispatch.MaxConcurrent < 1 || opts.Dispatch.MaxAttempts < 1 || !operationPlanKey(opts.Dispatch.Owner) {
			return OperationTurn{}, errors.New("loom: operation dispatch needs a positive concurrency limit, attempt budget and owner")
		}
		run.Dispatch, run.Children = opts.Dispatch, plan.queuedChildren()
	} else if opts.Dispatch != (OperationDispatch{}) && opts.Dispatch != run.Dispatch {
		return OperationTurn{}, errors.New("loom: operation dispatch settings are frozen")
	}
	// The stored state is what a hold keeps and the history compares with.
	before := run
	before.Children, before.Controls = slices.Clone(run.Children), maps.Clone(run.Controls)
	joining := !run.Joined
	var next time.Time
	var cmds []Command
	draft := operationRunDraft{id: operationID, revision: revision}
	propose := func() error {
		run.Hold = nil
		if err := run.setClose(opts.Close, plan.Deadline); err != nil {
			return err
		}
		var actions []OperationAction
		actions, next = run.advance(plan, l.At)
		// Encode the snapshots before handing actions to product code.
		if err := draft.encode(&run, before, prior); err != nil {
			return err
		}
		var err error
		draft.startBy, cmds, err = operationCommands(actions, build)
		return err
	}
	// Nothing is computed until the product was asked about every unfinished
	// child, and nothing of it is kept if a command cannot be built after all.
	var held *OperationHold
	if look := versionOf(said.version); !run.Joined && at != look {
		held = &OperationHold{Code: NoWorkflowHandler, Reason: otherVersion(at, look),
			Remedy: "migrate the instance to a version that this build has a migration to: that moves the operation too"}
	} else {
		held = opts.unreadPolicy(plan, run)
	}
	if held == nil {
		var policy OperationPolicy
		if policy, err = c.operationPolicy(ctx, parent, plan, run.PolicyRevision); err == nil {
			err = said.samePolicy(operationID, policy)
		}
		if err == nil {
			err = opts.askSupports(plan, policy, run.OperationRun)
		}
		if err == nil {
			err = propose()
		}
		var unsupported *unsupportedChildError
		if errors.As(err, &unsupported) {
			held = &OperationHold{Code: UnsupportedOperationChild, Child: unsupported.child, Reason: unsupported.reason,
				Remedy: "deploy a build that supports it, or migrate the policy"}
		}
	}
	if held != nil {
		run, cmds, draft.startBy = before, nil, time.Time{}
		held.Since, held.Release, held.Owner = l.At, c.release, run.Dispatch.Owner
		run.setHold(*held)
		next = run.Hold.Deadline
		err = draft.encode(&run, before, prior)
	}
	if err != nil {
		return OperationTurn{}, err
	}
	outcome, err := evaluateOperationOutcome(plan, run.OperationRun)
	if err != nil {
		return OperationTurn{}, err
	}
	said.operations = append(said.operations, draft)
	said.operationCommands = append(said.operationCommands, cmds...)
	name := operationWaitPrefix + operationID
	if run.Joined {
		said.stopped = append(said.stopped, name)
	} else {
		wait := Wait{Name: name, Owner: run.Dispatch.Owner, Deadline: next}
		if run.Hold != nil {
			wait.Reason = run.Hold.Code
		}
		said.waits = append(said.waits, wait)
	}
	return OperationTurn{Run: run.OperationRun, Joining: joining && run.Joined, Outcome: outcome, Held: run.Hold}, nil
}

// otherVersion is why a look does not advance an operation that is at another version. The
// row of its instance has the plan's version, but for a few cases (newLoopVersionSQL): v0.223.0
// has made it, or the event came just as the look that froze the plan ended.
func otherVersion(plan, look int) string {
	return fmt.Sprintf("its plan was frozen at version %d or moved to it, and this look is that of version %d", plan, look)
}

// queuedChildren is the children of a run before its first turn.
func (p OperationPlan) queuedChildren() (children []OperationChildRun) {
	for _, group := range p.Groups {
		for _, child := range group.Children {
			children = append(children, OperationChildRun{ID: child.ID, Deadline: child.Deadline, Status: OperationQueued})
		}
	}
	return children
}

// encode stages the run for settlement. A revision is checked even on a no-op
// turn, which has no snapshot: a concurrent finish or intervention can change
// which actions and commands this look should commit.
func (d *operationRunDraft) encode(run *OperationControlledRun, before OperationControlledRun, prior []byte) (err error) {
	d.raw, d.history, d.joined = nil, nil, run.Joined
	raw, err := json.Marshal(run)
	if err != nil || bytes.Equal(prior, raw) {
		return err
	}
	d.raw = raw
	d.history, err = json.Marshal(run.changedFrom(before, d.revision == 0))
	return err
}

func operationCommands(actions []OperationAction, build func(OperationAction) (Command, error)) (time.Time, []Command, error) {
	var cmds []Command
	var startBy time.Time
	for _, action := range actions {
		if build == nil {
			return time.Time{}, nil, errors.New("loom: operation action needs a command builder")
		}
		action.Child.Finish = action.Child.Finish.own() // the run has this one
		cmd, err := build(action)
		if err != nil {
			return time.Time{}, nil, unsupportedAt(action.Child.ID, err)
		}
		if cmd == nil {
			return time.Time{}, nil, errors.New("loom: operation action needs a command")
		}
		cmds = append(cmds, cmd)
		if action.Kind == OperationStartAttempt {
			startBy = earlierOperationTime(startBy, action.Child.Deadline)
		}
	}
	return startBy, cmds, nil
}

func (r *OperationRun) setClose(close *OperationClose, deadline time.Time) error {
	if close == nil {
		return nil
	}
	next := *close
	next.Deadline = next.Deadline.UTC()
	switch next.Mode {
	case OperationCloseCancel:
		if next.Owner != "" || !next.Deadline.IsZero() {
			return errors.New("loom: cancel takes no close owner or deadline")
		}
	case OperationCloseWait:
		if next.Owner != "" || next.Deadline.IsZero() || next.Deadline.After(deadline) {
			return errors.New("loom: wait needs a close deadline within the plan and takes no owner")
		}
	case OperationCloseTransfer:
		if !operationPlanKey(next.Owner) || !next.Deadline.IsZero() {
			return errors.New("loom: transfer needs a close owner and takes no deadline")
		}
	default:
		return errors.New("loom: unknown operation close mode")
	}
	if r.Close != nil && *r.Close != next {
		return errors.New("loom: operation close request is frozen")
	}
	if !r.Joined {
		r.Close = &next
	}
	return nil
}

func (r *OperationControlledRun) advance(plan OperationPlan, at time.Time) ([]OperationAction, time.Time) {
	if r.Joined {
		return nil, time.Time{}
	}
	var actions []OperationAction
	for i := range r.Children {
		child := &r.Children[i]
		if r.Controls[child.ID] == OperationChildStopPending {
			before := *child
			before.Status, before.Reason = OperationRunning, ""
			actions = append(actions, OperationAction{Kind: OperationStopAttempt, OperationID: plan.ID, Child: before, Reason: child.Reason})
			delete(r.Controls, child.ID)
		}
		if !child.Status.unfinished() {
			continue
		}
		if action := r.disposition(plan.ID, child, at); action != nil {
			actions = append(actions, *action)
		}
	}
	if r.Close == nil {
		actions = append(actions, r.dispatchReady(plan, at)...)
	}
	var next time.Time
	running := 0
	for _, child := range r.Children {
		if child.Status.unfinished() {
			next = earlierOperationTime(next, r.childDeadline(child))
		}
		if child.Status == OperationRunning {
			running++
		}
	}
	if running < r.Dispatch.MaxConcurrent {
		for _, child := range r.Children {
			if child.Status == OperationRetryWait && r.Controls[child.ID] != OperationChildPaused {
				next = earlierOperationTime(next, child.Finish.Failure.RetryAt)
			}
		}
	}
	r.Joined = next.IsZero()
	return actions, next
}

func (r *OperationRun) childDeadline(child OperationChildRun) time.Time {
	if r.Close != nil && r.Close.Mode == OperationCloseWait {
		return earlierOperationTime(child.Deadline, r.Close.Deadline)
	}
	return child.Deadline
}

func (r *OperationControlledRun) disposition(operationID string, child *OperationChildRun, at time.Time) *OperationAction {
	before := *child
	switch {
	case r.Close != nil && r.Close.Mode == OperationCloseTransfer:
		child.Status, child.Reason = OperationTransferred, "parent_transfer"
		delete(r.Controls, child.ID)
		return &OperationAction{Kind: OperationHandOffChild, OperationID: operationID, Child: before, Owner: r.Close.Owner, Reason: child.Reason}
	case r.Close != nil && r.Close.Mode == OperationCloseCancel:
		child.Status, child.Reason = OperationCancelled, "parent_cancel"
	case r.Close != nil && before.Status != OperationRunning:
		child.Status, child.Reason = OperationCancelled, "parent_wait"
	case r.Close != nil && !at.Before(r.Close.Deadline) && !r.Close.Deadline.After(before.Deadline):
		child.Status, child.Reason = OperationCancelled, "parent_wait_deadline"
	case !at.Before(before.Deadline):
		child.Status, child.Reason = OperationFailed, "child_deadline"
	default:
		return nil
	}
	delete(r.Controls, child.ID)
	if before.Status == OperationRunning {
		return &OperationAction{Kind: OperationStopAttempt, OperationID: operationID, Child: before, Reason: child.Reason}
	}
	return nil
}

func (r *OperationControlledRun) dispatchReady(plan OperationPlan, at time.Time) []OperationAction {
	children := make(map[string]*OperationChildRun, len(r.Children))
	deps := make(map[string][]string, len(r.Children))
	free := r.Dispatch.MaxConcurrent
	for i := range r.Children {
		child := &r.Children[i]
		children[child.ID] = child
		if child.Status == OperationRunning {
			free--
		}
	}
	for _, group := range plan.Groups {
		for _, child := range group.Children {
			deps[child.ID] = child.DependsOn
		}
	}

	// Resolve failed dependencies before scheduling. The frozen graph is
	// acyclic, and a child may precede its prerequisite in plan order.
	checked := make(map[string]bool)
	var check func(*OperationChildRun) bool
	check = func(child *OperationChildRun) bool {
		if child.Status == OperationQueued && !checked[child.ID] {
			checked[child.ID] = true
			for _, id := range deps[child.ID] {
				if check(children[id]) {
					child.Status, child.Reason = OperationFailed, "dependency_failed"
					delete(r.Controls, child.ID)
					break
				}
			}
		}
		return !child.Status.unfinished() && child.Status != OperationSucceeded
	}

	var actions []OperationAction
	for i := range r.Children {
		child := &r.Children[i]
		if check(child) || r.Controls[child.ID] == OperationChildPaused || free <= 0 {
			continue
		}
		switch child.Status {
		case OperationRetryWait:
			if child.Finish.Failure.RetryAt.After(at) {
				continue
			}
		case OperationQueued:
			if slices.ContainsFunc(deps[child.ID], func(id string) bool { return children[id].Status != OperationSucceeded }) {
				continue
			}
		default:
			continue
		}
		child.Status, child.Attempt, child.Finish = OperationRunning, child.Attempt+1, nil
		child.PolicyRevision = r.PolicyRevision
		actions = append(actions, OperationAction{Kind: OperationStartAttempt, OperationID: plan.ID, Child: *child})
		free--
	}
	return actions
}

func earlierOperationTime(a, b time.Time) time.Time {
	if a.IsZero() || b.Before(a) {
		return b
	}
	return a
}
