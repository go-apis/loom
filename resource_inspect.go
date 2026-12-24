package loom

import (
	"context"
	"time"

	"github.com/google/uuid"
)

// What ResourceInspection.NextAction can say.
const (
	ResourceActionStart     = "start"     // Loom starts it, by the deadline if one is set
	ResourceActionReconcile = "reconcile" // Loom looks for the instance, or how it stands
	ResourceActionResolve   = "resolve"   // the deadline passed: an operator must establish what became of the start
	ResourceActionObserve   = "observe"   // it runs
	ResourceActionDecide    = "decide"    // it ended: the loop restarts or releases it
	ResourceActionRelease   = "release"   // it is to be stopped and released
	ResourceActionWait      = "wait"      // queued behind an earlier attempt, or barred
)

// ResourceInspection is an operator's view of one attempt. It holds neither
// the spec nor the backend's identity of the instance.
type ResourceInspection struct {
	ResourceRecord
	Scope                                         ResourceScope
	Incarnation, Aggregate, Namespace, InstanceID string
	Notes                                         []ResourceNote
	ClaimEpoch, BarrierGeneration                 uint64
	NextAction                                    string // empty once released
	LastConfirmedAt                               *time.Time
	// Deadline is when a start's time runs out. An unresolved start passes
	// it without failing: from then on it needs an operator.
	Deadline *time.Time
}

// Resources reads every retained attempt of one instance, by name and
// attempt. It authorizes nobody: expose it only to trusted operators.
func (c *Client) Resources(ctx context.Context, aggregate, namespace string, id uuid.UUID) ([]ResourceInspection, error) {
	in := loopInstance{aggregate, namespace, id}
	marks, err := c.resourceMarks(ctx, in)
	if err != nil {
		return nil, err
	}
	attempts, err := c.queryResourceAttempts(ctx, c.db, resourceInstanceIs+` ORDER BY name, attempt, seq`, c.resourceInstanceArgs(in)...)
	if err != nil {
		return nil, err
	}
	now, err := c.agentClock(ctx, c.db)
	if err != nil {
		return nil, err
	}
	out := make([]ResourceInspection, 0, len(attempts))
	held := map[string]bool{} // names with an unreleased attempt so far
	for _, a := range attempts {
		mark := marks[a.name]
		r := ResourceInspection{
			ResourceRecord: a.record(held[a.name] && a.status == resourceRequested, mark.barred),
			Scope:          a.key(c.reg.Service).Scope,
			Incarnation:    a.incarnation.String(), Aggregate: aggregate, Namespace: namespace, InstanceID: id.String(),
			ClaimEpoch: uint64(a.claimEpoch), BarrierGeneration: uint64(mark.generation),
			LastConfirmedAt: a.observedAt, Deadline: c.resourceDeadline(a),
		}
		for _, n := range a.notes {
			r.Notes = append(r.Notes, n.public())
		}
		r.NextAction = a.nextAction(r.Queued || mark.barred || mark.generation != a.barrier, r.Deadline, now)
		held[a.name] = held[a.name] || a.status != resourceReleased
		out = append(out, r)
	}
	return out, nil
}

func (a resourceAttempt) nextAction(withheld bool, deadline *time.Time, now time.Time) string {
	switch {
	case a.status == resourceReleased:
		return ""
	case a.uncertainStart && deadline != nil && !now.Before(*deadline):
		return ResourceActionResolve
	case a.uncertainStart:
		return ResourceActionReconcile
	case a.desired == resourceRelease:
		return ResourceActionRelease
	case a.status == resourceRequested && withheld:
		return ResourceActionWait
	case a.status == resourceRequested:
		return ResourceActionStart
	case a.status == ResourceRunning:
		return ResourceActionObserve
	case a.status == resourceStarting, a.status == resourceUnknown:
		return ResourceActionReconcile
	}
	return ResourceActionDecide
}

// resourceDeadline is when the time to start an attempt ends: nil before its
// first try and once the start is settled. An uncertain start with no try on
// record, in a restored store, counts from when it opened.
func (c *Client) resourceDeadline(a resourceAttempt) *time.Time {
	from := a.firstStartAt
	if a.uncertainStart && from == nil {
		from = &a.openedAt
	}
	if from == nil || !a.uncertainStart && a.status != resourceRequested {
		return nil
	}
	at := from.Add(c.resourceStartTimeout(a))
	return &at
}
