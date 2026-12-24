package loom

import (
	"context"
	"fmt"
	"slices"
	"time"
)

// The resource runner starts what committed looks hold, and finds out what
// became of starts whose outcome is not known (spec §6.3). It works from the
// store alone: a look's commit only wakes it, and it reads what is due every
// LoopSoon, so a wake-up lost to a crash or another instance costs no more
// than that. An uncertain start is never repeated blindly. The runner looks
// for the instance first, and launches the same key again only if the driver
// is safe to replay and time is left.
//
// It leaves an attempt to release alone: nothing here stops or releases one,
// and its successor stays queued.

const (
	// resourceStartTimeout is the start_timeout of a definition without one.
	resourceStartTimeout = 5 * time.Minute
	// resourceCallTimeout bounds one Find or Alive.
	resourceCallTimeout = 5 * time.Second
	// resourceWorkers bounds the attempts of each lane in work at once.
	resourceWorkers = 8
)

// resourceLanes are the kinds of due work. Each has workers of its own, so
// starts that hang do not hold up adoption.
var resourceLanes = [...]string{
	`desired='hold' AND status='requested' AND NOT uncertain_start`,
	`desired='hold' AND (uncertain_start OR status IN ('starting', 'unknown'))`,
}

func (c *Client) nudgeResources() {
	select {
	case c.resourceNudge <- struct{}{}:
	default:
	}
}

// electsResourceRunner reports that the service's leader does this work.
// Local drivers have one controller by their host lock, and SQLite one by
// nature.
func (c *Client) electsResourceRunner() bool {
	return c.resourceRunner && c.pool != nil && !c.localResources()
}

// startResourceRunner works on due attempts until ctx ends. The channel it
// answers closes once no driver call is left running.
func (c *Client) startResourceRunner(ctx context.Context) <-chan struct{} {
	if !c.resourceRunner {
		return nil
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		select {
		case <-ctx.Done():
		case <-c.beatReady():
			c.runResources(ctx)
		}
	}()
	return done
}

type resourceWorked struct {
	lane    int
	outside string
	again   bool // the attempt moved on, which may have made something due
}

func (c *Client) runResources(ctx context.Context) {
	worked := make(chan resourceWorked)
	var busy [len(resourceLanes)]map[string]bool // by outside name
	for i := range busy {
		busy[i] = map[string]bool{}
	}
	defer func() {
		for _, lane := range busy {
			for range lane {
				<-worked
			}
		}
	}()
	t := time.NewTicker(LoopSoon)
	defer t.Stop()
	for {
		if c.newest() && (!c.electsResourceRunner() || c.leading()) {
			if err := c.dispatchResources(ctx, busy[:], worked); err != nil && ctx.Err() == nil {
				c.log.ErrorContext(ctx, "resource runner failed", "error", err)
			}
		}
		for wait := true; wait; {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				wait = false
			case <-c.resourceNudge:
				wait = false
			case w := <-worked:
				delete(busy[w.lane], w.outside)
				wait = !w.again
			}
		}
	}
}

// dispatchResources gives each lane's free workers its longest due attempts.
func (c *Client) dispatchResources(ctx context.Context, busy []map[string]bool, worked chan<- resourceWorked) error {
	// A quarantined store holds everything. Start has said so.
	b, err := c.readResourceBinding(ctx, c.db, "")
	if err != nil || b == nil || !b.Trusted {
		return err
	}
	for lane, only := range resourceLanes {
		if len(busy[lane]) >= resourceWorkers {
			continue
		}
		// A worker's attempt stays due until it is claimed.
		due, err := c.dueResourceAttempts(ctx, resourceWorkers, only)
		if err != nil {
			return err
		}
		for _, a := range due {
			if busy[lane][a.outside] || len(busy[lane]) >= resourceWorkers {
				continue
			}
			busy[lane][a.outside] = true
			go func() { worked <- resourceWorked{lane, a.outside, c.workDueResource(ctx, a)} }()
		}
	}
	return nil
}

func (c *Client) workDueResource(ctx context.Context, a resourceAttempt) (accepted bool) {
	log := c.log.With("aggregate", a.instance.aggregate, "namespace", a.instance.namespace, "id", a.instance.id,
		"resource", a.name, "attempt", a.attempt, "outside", a.outside, "driver", a.driver)
	defer func() {
		// A driver that panics does not take the process. Its claim runs out
		// and the attempt is looked into. The value may hold backend text.
		if r := recover(); r != nil {
			log.ErrorContext(ctx, "resource driver panicked", "type", fmt.Sprintf("%T", r))
		}
	}()
	accepted, err := c.advanceResource(ctx, a)
	if err != nil && ctx.Err() == nil {
		log.ErrorContext(ctx, "resource work failed: it is tried again", "error", err)
	}
	if !accepted {
		return false
	}
	if now, err := c.resourceAttempt(ctx, c.db, a); err == nil && now.status == resourceUnknown && a.status != resourceUnknown {
		log.WarnContext(ctx, "resource is unknown: it is looked for until the deadline, and after it an operator must resolve it",
			"error", safeResourceError(now.err), "deadline", c.resourceDeadline(now))
	}
	return true
}

// advanceResource does the next piece of work on a held attempt.
func (c *Client) advanceResource(ctx context.Context, a resourceAttempt) (accepted bool, err error) {
	entered := time.Now() // before the store's clock, so end is never late
	now, err := c.agentClock(ctx, c.db)
	if err != nil {
		return false, err
	}
	// Every try of a start shares the time the first one was given.
	budget := c.resourceStartTimeout(a)
	if a.firstStartAt != nil {
		budget -= now.Sub(*a.firstStartAt)
	}
	end := entered.Add(budget)
	// A last try cut short would turn a known failure into an unknown one.
	spent := a.firstStartAt != nil && budget < LoopSoon

	if a.status == resourceRequested && !a.uncertainStart {
		if !spent {
			return c.launchResource(ctx, a, end)
		}
		return c.workResource(ctx, a, c.loopWorker, resourceCallTimeout, false, func(context.Context, ResourceDriver, resourceAttempt) resourceAnswer {
			if budget > 0 { // it fails at its deadline, not before
				return resourceAnswer{status: resourceRequested, err: ResourceStartRefused, retry: budget}
			}
			return resourceAnswer{status: resourceStartFailed, err: ResourceStartRefused}
		})
	}

	// Look again after as long as it has been unresolved, up to LoopEvery.
	since := a.openedAt
	if a.firstStartAt != nil {
		since = *a.firstStartAt
	}
	wait := min(max(now.Sub(since), LoopBackoffFirst), LoopEvery)
	var missing *resourceAttempt // the claim that found nothing, and may launch
	accepted, err = c.workResource(ctx, a, c.loopWorker, 2*resourceCallTimeout, false, func(ctx context.Context, d ResourceDriver, claim resourceAttempt) resourceAnswer {
		h := ResourceHandle{Key: claim.key(c.reg.Service), Ref: claim.ref}
		if len(claim.ref) == 0 {
			var found bool
			var err error
			if h, found, err = findResource(ctx, d, h.Key); err != nil {
				return resourceAnswer{status: resourceUnknown, err: resourceErrorCode(err), uncertain: true, retry: wait}
			}
			if !found && d.ReplaySafe() && !spent {
				missing = &claim
				return resourceAnswer{status: resourceStarting, err: claim.err, uncertain: true}
			}
			if !found {
				return resourceAnswer{status: resourceUnknown, err: ResourceStartUnresolved, uncertain: true, retry: wait}
			}
		}
		return observeResource(ctx, d, h, wait)
	})
	if err != nil || !accepted || missing == nil {
		return accepted, err
	}
	// The next claim succeeds only on the row exactly as this one left it.
	next := *missing
	next.status = resourceStarting
	next.observationRev++
	return c.launchResource(ctx, next, end)
}

// launchResource calls Start once, with the time left until end.
func (c *Client) launchResource(ctx context.Context, a resourceAttempt, end time.Time) (accepted bool, err error) {
	return c.workResource(ctx, a, c.loopWorker, time.Until(end), true, func(ctx context.Context, d ResourceDriver, claim resourceAttempt) resourceAnswer {
		key := claim.key(c.reg.Service)
		h, err := d.Start(ctx, key, slices.Clone(claim.spec))
		if err == nil {
			err = verifyResourceHandle(key, h)
		}
		backoff := LoopBackoff(claim.startTries)
		switch {
		case err == nil && claim.startTries > 1:
			// A replay may answer with an instance that has already ended.
			return observeResource(ctx, d, h, backoff)
		case err == nil:
			return resourceAnswer{status: ResourceRunning, handle: &h, last: &ResourceStatus{State: ResourceRunning}, retry: LoopEvery}
		case resourceErrorCode(err) == ResourceStartRefused:
			// Due no later than the end of the budget, to report the failure.
			return resourceAnswer{status: resourceRequested, err: ResourceStartRefused, retry: max(min(backoff, time.Until(end)), time.Millisecond)}
		}
		return resourceAnswer{status: resourceStarting, err: resourceErrorCode(err), uncertain: true, retry: backoff}
	})
}

// findResource is Find, bounded, with the match verified.
func findResource(ctx context.Context, d ResourceDriver, key ResourceKey) (h ResourceHandle, found bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, resourceCallTimeout)
	defer cancel()
	if h, found, err = d.Find(ctx, key); err == nil && found {
		err = verifyResourceHandle(key, h)
	}
	return h, found, err
}

// observeResource says how a verified instance stands. That it exists
// settles its start, even when the probe fails.
func observeResource(ctx context.Context, d ResourceDriver, h ResourceHandle, wait time.Duration) resourceAnswer {
	ctx, cancel := context.WithTimeout(ctx, resourceCallTimeout)
	defer cancel()
	status, err := d.Alive(ctx, h)
	last := ResourceRecord{Last: &status}.public().Last
	if err != nil || last == nil {
		return resourceAnswer{status: resourceUnknown, handle: &h, err: ResourceDriverError, retry: wait}
	}
	answer := resourceAnswer{status: last.State, handle: &h, last: last}
	if last.State == ResourceRunning {
		answer.retry = LoopEvery
	}
	return answer
}

func (c *Client) resourceStartTimeout(a resourceAttempt) time.Duration {
	for _, aggregate := range c.reg.Aggregates {
		if aggregate.Name != a.instance.aggregate {
			continue
		}
		for _, def := range aggregate.Resources {
			if def.Name == a.name && def.StartTimeout > 0 {
				return def.StartTimeout
			}
		}
	}
	return resourceStartTimeout
}
