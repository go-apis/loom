package loom

import (
	"context"
	"errors"
	"time"
)

// A client without Config.ResourceRunner never works on held resources, and
// if all of a service's clients are like that nothing else would say so. So
// each of them that would lead the processes looks every LoopEvery whether
// work is left undone, and warns once until that is over. Where no client
// stands for the process lease, every one of them does.

// declaresResources reports that the service's schema has held resources. To a
// client with Config.ResourcesDisabled they are as undeclared: it needs no
// binding, and learns from the store whether anything is held.
func (c *Client) declaresResources() bool {
	if c.resourcesDisabled {
		return false
	}
	for _, aggregate := range c.reg.Aggregates {
		if len(aggregate.Resources) > 0 {
			return true
		}
	}
	return false
}

// unworkedResource is the attempt that has waited longest for a controller.
// While it is the same one, unclaimed, nobody has got to it.
type unworkedResource struct {
	outside  string
	epoch    int64
	revision int64
}

func (c *Client) watchUnworkedResources(ctx context.Context, elected bool) {
	t := c.clock.NewTicker(ctx, LoopEvery)
	defer t.Stop()
	var was *unworkedResource
	warned := false
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C():
		}
		if !c.newest() || elected && !c.leading() {
			was, warned = nil, false // the leader's to tell
			continue
		}
		now, err := c.unworkedResource(ctx)
		if err != nil {
			if ctx.Err() == nil {
				c.log.WarnContext(ctx, "looking for resource work that nobody does", "error", err)
			}
			continue
		}
		// One look may fall into a hand-over, so it takes two.
		if now != nil && was != nil && *now == *was && !warned {
			warned = true
			c.log.WarnContext(ctx, "resource work is due and no client does it: nothing is started, probed, stopped or swept until a client with Config.ResourceRunner runs",
				"outside", now.outside, "for", LoopEvery.String())
		}
		warned = warned && now != nil
		was = now
	}
}

// unworkedResource answers the attempt that is due longest if no controller
// shows: none leads the resource work, and none has a claim. A controller
// with local drivers has no lead to see. An untrusted driver has no work.
func (c *Client) unworkedResource(ctx context.Context) (*unworkedResource, error) {
	b, err := c.readResourceBinding(ctx, c.db, "")
	if err != nil || b == nil || !b.trustsAny() {
		return nil, err
	}
	if c.pool != nil && !c.localResources() {
		var pid int32
		var app string
		err := c.db.QueryRow(ctx, leaseHolder, c.resourceLead().key(c.reg.Service)).Scan(&pid, &app)
		if !errors.Is(err, ErrNoRows) {
			return nil, err
		}
	}
	var claimed bool
	if err := c.db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM loom_resources
		WHERE installation=$1 AND service=$2 AND status<>'released' AND lease_until > clock_timestamp()
		AND lease_until <= clock_timestamp() + $3 * interval '1 microsecond')`, // none is longer (boundResourceTimes)
		c.resourceInstallation(), c.reg.Service, longestResourceLease().Microseconds()).Scan(&claimed); err != nil || claimed {
		return nil, err
	}
	// By lane, as the runner reads it, so that each has its index.
	var first *resourceAttempt
	trusted := c.trustedDrivers(*b)
	for _, only := range resourceLanes {
		due, err := c.dueAttemptsOf(ctx, trusted, 1, only)
		if err != nil {
			return nil, err
		}
		if len(due) > 0 && (first == nil || due[0].dueAt().Before(first.dueAt())) {
			first = &due[0]
		}
	}
	if first == nil {
		return nil, nil
	}
	return &unworkedResource{first.outside, first.claimEpoch, first.observationRev}, nil
}

func (a resourceAttempt) dueAt() time.Time {
	if a.retryAt != nil {
		return *a.retryAt
	}
	return a.openedAt
}
