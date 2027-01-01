package loom

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/go-apis/loom/internal/replay"
)

// A finished operation can be replayed under another policy revision (ADR
// 0022, V10). A policy decides only what the commands of an operation say: what
// is started, stopped and handed off, and when, follows from the frozen plan
// and from what was reported. So the recorded history gives every action, and
// the product's command builder gives the command of each under both policies.

// OperationPolicyTrial is another policy revision to replay a finished
// operation under (Client.CompareOperationPolicy).
type OperationPolicyTrial struct {
	// To is the revision to try: one that a registered OperationMigration
	// leads to from the revision that the plan was frozen with, or that one.
	To string
	// Build is the command builder of the looks of this build. It returns the
	// command for an action under a policy, as the function given to
	// AdvanceOperation does under the policy in use, and only constructs it. It
	// is asked twice about each action. Nothing dispatches what it returns.
	Build func(policy OperationPolicy, action OperationAction) (Command, error)
	// Supports is what the looks of this build pass as
	// OperationAdvance.Supports. It is asked about every child under To. Nil
	// supports every child.
	Supports func(policy OperationPolicy, child OperationChild) error
	// Ignore is the paths that are not compared, such as "commands.data.run_id"
	// for a value that Build makes up each time, or "commands.fire_at".
	Ignore []string
}

// OperationPolicyComparison is what another policy revision would have changed
// in a finished operation. It holds command payloads in plain text.
type OperationPolicyComparison struct {
	OperationID string `json:"operation_id"`
	// Tried is the policy at OperationPolicyTrial.To.
	Tried OperationPolicy `json:"tried"`
	// Actions is how many recorded actions were compared.
	Actions int `json:"actions"`
	// Children is exactly those with a command that differs, in plan order.
	Children []OperationPolicyDifference `json:"children"`
	// Unsupported is every child that Supports refuses under To, in plan order,
	// also one that never got a command. A look holds an operation as long as an
	// unfinished child is refused. The comparison goes on, as if only the
	// refused children got no command.
	Unsupported []UnsupportedOperationPolicy `json:"unsupported,omitempty"`
}

// OperationPolicyDifference is a child whose commands differ. The first one is
// where the two policies part.
type OperationPolicyDifference struct {
	Child    string                       `json:"child"`
	Commands []OperationCommandDifference `json:"commands"`
}

// OperationCommandDifference is one recorded action of a child, with its
// command under both policies.
type OperationCommandDifference struct {
	Action  OperationActionKind `json:"action"`
	Attempt int                 `json:"attempt"`
	// Version is the run's version that recorded the action, and At when.
	Version int64     `json:"version"`
	At      time.Time `json:"at"`
	// PolicyRevision is the one that was in use then.
	PolicyRevision string `json:"policy_revision"`
	// Recorded is the command under that policy, and Compared the one under the
	// policy tried. Each is one command, or those of a batch.
	Recorded []ComparedCommand `json:"recorded"`
	Compared []ComparedCommand `json:"compared"`
	// Unsupported is why this build has no command under the policy tried.
	// Compared is empty then.
	Unsupported string `json:"unsupported,omitempty"`
}

// ComparedCommand is a command in a comparable form.
type ComparedCommand = replay.Command

// recordedAction is an action that a turn of the past asked a command for.
type recordedAction struct {
	OperationAction
	version int64
	at      time.Time
	policy  string // the revision in use
}

// CompareOperationPolicy replays a finished operation against its recorded
// history under another policy revision, and lists each child whose commands
// would differ, with both. The history gives the actions: the same attempts,
// finishes, interventions, stops and deadlines. Loom does not store the
// commands of the past, so trial.Build makes both: that of the policy in use at
// the time, and that of the policy tried. Both get the action as it was
// recorded, so the revision that an attempt began under is no difference.
//
// It dispatches nothing and writes nothing. Build, Supports and the registered
// migration are the product's code, which Loom cannot keep from making calls of
// their own. Use it on a service's client, or on that of a replay
// (loomtest.OpenReplay) with a captured fixture, which is a trial and has gaps yet.
//
// It fails for an operation that has not joined, for one whose history does not
// go back to its first turn (ErrOperationHistoryGap), and without a registered
// migration (ErrOperationMigrationRefused). The caller authorizes access to the
// parent in its namespace.
func (c *Client) CompareOperationPolicy(ctx context.Context, parent ChildRef, operationID string, trial OperationPolicyTrial) (OperationPolicyComparison, error) {
	var none OperationPolicyComparison
	if !operationPlanKey(operationID) || !operationPlanKey(trial.To) || trial.Build == nil {
		return none, errors.New("loom: comparing an operation's policy needs an operation ID, a policy revision and a command builder")
	}
	plan, found, err := c.OperationPlan(ctx, parent.Aggregate, parent.Namespace, parent.ID, operationID)
	if err != nil {
		return none, err
	}
	if !found {
		return none, fmt.Errorf("%w: %q", ErrOperationNotFrozen, operationID)
	}
	actions, err := c.recordedActions(ctx, parent, plan)
	if err != nil {
		return none, err
	}
	inUse, err := c.recordedPolicies(ctx, parent, plan)
	if err != nil {
		return none, err
	}
	tried := OperationPolicy{Revision: trial.To}
	if tried.Policy, err = c.migratedPolicy(ctx, parent, plan, inUse(0, plan.PolicyRevision), trial.To); err != nil {
		return none, err
	}

	out := OperationPolicyComparison{OperationID: operationID, Tried: tried, Actions: len(actions)}
	refused := map[string]string{}
	queued := OperationRun{Children: plan.queuedChildren()} // so that it is asked about all
	if err := (OperationAdvance{Supports: trial.Supports}).eachUnsupported(plan, tried, queued, func(u *unsupportedChildError) {
		refused[u.child] = u.reason
		out.Unsupported = append(out.Unsupported, UnsupportedOperationPolicy{Child: u.child, Reason: u.reason})
	}); err != nil {
		return none, err
	}

	differ := map[string][]OperationCommandDifference{}
	for _, a := range actions {
		d := OperationCommandDifference{Action: a.Kind, Attempt: a.Child.Attempt, Version: a.version, At: a.at, PolicyRevision: a.policy}
		if d.Recorded, err = trial.command(c.reg, inUse(a.version, a.policy), a); err != nil {
			return none, err
		}
		if d.Unsupported = refused[a.Child.ID]; d.Unsupported == "" {
			var unsupported *unsupportedChildError
			if d.Compared, err = trial.command(c.reg, tried, a); errors.As(err, &unsupported) {
				d.Unsupported = unsupported.reason
			} else if err != nil {
				return none, err
			}
		}
		found, err := (&replay.Record{Commands: d.Recorded}).Compare(&replay.Record{Commands: d.Compared}, trial.Ignore...)
		if err != nil {
			return none, err
		}
		if len(found) > 0 || d.Unsupported != "" {
			differ[a.Child.ID] = append(differ[a.Child.ID], d)
		}
	}
	for _, child := range queued.Children {
		if commands := differ[child.ID]; commands != nil {
			out.Children = append(out.Children, OperationPolicyDifference{Child: child.ID, Commands: commands})
		}
	}
	return out, nil
}

// command is what the product's builder makes of an action under a policy.
func (t OperationPolicyTrial) command(reg *Registry, policy OperationPolicy, a recordedAction) ([]ComparedCommand, error) {
	_, cmds, err := operationCommands([]OperationAction{a.OperationAction}, func(action OperationAction) (Command, error) {
		return t.Build(policy.own(), action)
	})
	var described []ComparedCommand
	if err == nil {
		described, err = reg.describeCommand(cmds[0], a.at, "", func(sc *scheduledCommand) time.Time {
			if sc.in != nil {
				return a.at.Add(*sc.in) // as if After had been called then
			}
			return sc.at
		})
	}
	if err != nil {
		return nil, fmt.Errorf("loom: %s of attempt %d of child %q under policy revision %q: %w", a.Kind, a.Child.Attempt, a.Child.ID, policy.Revision, err)
	}
	return described, nil
}

// recordedPolicies answers the policy at a revision that was in use at a
// version of the run.
func (c *Client) recordedPolicies(ctx context.Context, parent ChildRef, plan OperationPlan) (func(version int64, revision string) OperationPolicy, error) {
	const page = 1000
	var records []OperationMigrationRecord
	for after := int64(0); ; after = records[len(records)-1].Version {
		next, err := c.OperationMigrations(ctx, parent, plan.ID, after, page)
		if err != nil {
			return nil, err
		}
		records = append(records, next...)
		if len(next) < page {
			break
		}
	}
	return func(version int64, revision string) OperationPolicy {
		policy := OperationPolicy{Revision: plan.PolicyRevision, Policy: plan.Policy}
		if revision == plan.PolicyRevision {
			return policy
		}
		for _, r := range records {
			if r.Version <= version && r.To == revision {
				policy = OperationPolicy{Revision: r.To, Policy: r.Policy}
			}
		}
		return policy
	}, nil
}

// recordedActions reads every action of a finished operation from its history,
// in the order of the turns.
func (c *Client) recordedActions(ctx context.Context, parent ChildRef, plan OperationPlan) ([]recordedAction, error) {
	run, version, _, err := c.readOperationRun(ctx, c.db, parent, plan.ID)
	if err != nil {
		return nil, err
	}
	if !run.Joined {
		return nil, fmt.Errorf("loom: operation %q has not finished", plan.ID)
	}
	var actions []recordedAction
	before := OperationControlledRun{OperationRun: OperationRun{Children: plan.queuedChildren()}}
	history, err := c.replayOperationHistory(ctx, parent, plan.ID, version, func(h *operationHistory, at time.Time) {
		for _, action := range h.run.actionsSince(before, plan.ID) {
			actions = append(actions, recordedAction{action, h.revision, at, h.run.policyInUse(plan)})
		}
		before = h.run
		before.Children, before.Controls = slices.Clone(before.Children), maps.Clone(before.Controls)
	})
	if err != nil {
		return nil, err
	}
	if !history.complete || history.revision != version {
		return nil, fmt.Errorf("%w: the first turns of operation %q were not recorded", ErrOperationHistoryGap, plan.ID)
	}
	return actions, nil
}

// actionsSince reads from two successive revisions what the turn between them
// asked commands for. It mirrors advance, disposition and dispatchReady. A
// finish and an intervention ask for none.
func (r *OperationControlledRun) actionsSince(before OperationControlledRun, operationID string) (actions []OperationAction) {
	for i, child := range r.Children {
		was := before.Children[i]
		action := OperationAction{OperationID: operationID, Child: was, Reason: child.Reason}
		switch {
		case before.Controls[child.ID] == OperationChildStopPending && r.Controls[child.ID] == "":
			action.Kind = OperationStopAttempt
			action.Child.Status, action.Child.Reason = OperationRunning, ""
		case child.Status == OperationRunning && child.Attempt > was.Attempt:
			action.Kind, action.Child, action.Reason = OperationStartAttempt, child, ""
		case child.Status == OperationTransferred && was.Status != OperationTransferred:
			action.Kind, action.Owner = OperationHandOffChild, r.Close.Owner
		case was.Status == OperationRunning && !child.Status.unfinished() && child.Finish == nil && r.Controls[child.ID] == "":
			action.Kind = OperationStopAttempt
		default:
			continue
		}
		actions = append(actions, action)
	}
	return actions
}
