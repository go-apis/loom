package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"
)

// The resource runner starts what committed looks hold, and finds out what
// became of starts whose outcome is not known (spec §6.3). It works from the
// store alone: a look's commit only wakes it, and it reads what is due every
// LoopSoon, so a wake-up lost to a crash or another instance costs no more
// than that. An uncertain start is never repeated blindly. The runner looks
// for the instance first, and launches the same key again only if the driver
// is safe to replay and time is left. It also observes what runs
// (resource_watch.go), and stops what is to be released
// (resource_release.go), and looks for orphans (resource_sweep.go). A failed
// probe never starts anything.

const (
	// resourceStartTimeout is the start_timeout of a definition without one.
	resourceStartTimeout = 5 * time.Minute
	// resourceCallTimeout bounds one Find or Alive.
	resourceCallTimeout = 5 * time.Second
	// resourceWorkers bounds the attempts of each lane in work at once.
	resourceWorkers = 8
)

// resourceLanes are the kinds of due work: to launch, to find out how things
// stand, and to release. Each has workers of its own, so starts or stops that
// hang do not hold up adoption or observation.
var resourceLanes = [...]string{
	`desired='hold' AND status='requested' AND NOT uncertain_start`,
	`desired='hold' AND (uncertain_start OR status IN ('starting', 'running', 'unknown'))`,
	`desired='release'`,
}

func (c *Client) nudgeResources() {
	select {
	case c.resourceNudge <- struct{}{}:
	default:
	}
}

// electsResourceRunner reports that one of the service's clients with
// Config.ResourceRunner is elected to do this work (resourceLead). Local
// drivers have one controller by their host lock, and SQLite one by
// nature.
func (c *Client) electsResourceRunner() bool {
	return c.runsResources() && c.usesResources() && c.pool != nil && !c.localResources()
}

// leadsResources reports that this controller is the one to work on the
// service's resources now. Where it is elected, a newer generation takes the
// lead over instead of just being there: only one that has ResourceRunner
// may keep an older one from the work.
func (c *Client) leadsResources() bool {
	if !c.electsResourceRunner() {
		return c.newest()
	}
	return c.resourceLeader.Load() && c.beatFresh()
}

// startResourceRunner works on due attempts until ctx ends. The channel it
// answers closes once no driver call is left running.
func (c *Client) startResourceRunner(ctx context.Context) <-chan struct{} {
	if !c.runsResources() {
		return nil
	}
	done := make(chan struct{})
	c.goClocked(ctx, "resource runner", func(ctx context.Context) {
		defer close(done)
		select {
		case <-ctx.Done():
		case <-c.beatReady():
			c.runResources(ctx)
		}
	})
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
		c.clock.Idle(ctx)
		for _, lane := range busy {
			for range lane {
				<-worked
			}
		}
	}()
	var watchers sync.WaitGroup
	defer watchers.Wait()
	var unwatch func()    // set while this controller observes
	var term int64        // the leadership under which it does
	var bounded time.Time // when boundResourceTimes last corrected all in this term
	defer func() {
		if unwatch != nil {
			unwatch()
		}
	}()
	t := c.clock.NewTicker(ctx, LoopSoon)
	defer t.Stop()
	for {
		leads, now := c.leadsResources(), c.resourceLeader.term.Load()
		// A lead lost and regained since the last turn is a new one as well.
		if unwatch != nil && (!leads || now != term) {
			unwatch()
			unwatch = nil
		}
		if leads {
			if unwatch == nil {
				unwatch, term = c.observeResources(ctx, &watchers), now
				bounded = time.Time{}
			}
			if at := c.clock.Now(); at.Sub(bounded) >= LoopEvery {
				if skipped, err := c.boundResourceTimes(ctx); err == nil && !skipped {
					bounded = at
				} else if err != nil && ctx.Err() == nil {
					c.log.ErrorContext(ctx, "resource times left by a store clock that stepped back were not corrected", "error", err)
				}
			}
			if err := c.dispatchResources(ctx, busy[:], worked); err != nil && ctx.Err() == nil {
				c.log.ErrorContext(ctx, "resource runner failed", "error", err)
			}
		}
		for wait := true; wait; {
			select {
			case <-ctx.Done():
				return
			case <-t.C():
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
	// A quarantined driver has nothing to do. Start has said so.
	b, err := c.readResourceBinding(ctx, c.db, "")
	if err != nil || b == nil || !b.trustsAny() {
		return err
	}
	trusted := c.trustedDrivers(*b)
	if err := c.hastenHintedResources(ctx); err != nil {
		return err
	}
	for lane, only := range resourceLanes {
		if len(busy[lane]) >= resourceWorkers {
			continue
		}
		// A worker's attempt stays due until it is claimed.
		due, err := c.dueAttemptsOf(ctx, trusted, resourceWorkers, only)
		if err != nil {
			return err
		}
		for _, a := range due {
			if busy[lane][a.outside] || len(busy[lane]) >= resourceWorkers {
				continue
			}
			busy[lane][a.outside] = true
			c.goClocked(ctx, "resource worker", func(ctx context.Context) {
				worked <- resourceWorked{lane, a.outside, c.workDueResource(ctx, a, c.advanceResource)}
			})
		}
	}
	return nil
}

// workDueResource does one piece of work on an attempt, and logs how it went.
func (c *Client) workDueResource(ctx context.Context, a resourceAttempt, work func(context.Context, resourceAttempt) (bool, error)) (accepted bool) {
	log := c.log.With("aggregate", a.instance.aggregate, "namespace", a.instance.namespace, "id", a.instance.id,
		"resource", a.name, "attempt", a.attempt, "outside", a.outside, "driver", a.driver)
	defer func() {
		// A driver that panics does not take the process. Its claim runs out
		// and the attempt is looked into. The value may hold backend text.
		if r := recover(); r != nil {
			log.ErrorContext(ctx, "resource driver panicked", "type", fmt.Sprintf("%T", r))
		}
	}()
	accepted, err := work(ctx, a)
	if err != nil && ctx.Err() == nil {
		log.ErrorContext(ctx, "resource work failed: it is tried again", "error", err)
	}
	if !accepted {
		return false
	}
	now, err := c.resourceAttempt(ctx, c.db, a)
	if err == nil && now.err == ResourceStopFailed && a.err != ResourceStopFailed {
		log.WarnContext(ctx, "resource stop failed: its loop is told, and the stop is tried again",
			"tries", now.stopTries, "since", now.firstStopAt)
	}
	if err == nil && now.status == ResourceUnknown && a.status != ResourceUnknown {
		switch {
		case now.uncertainStart:
			log.WarnContext(ctx, "resource is unknown: it is looked for until the deadline, and after it an operator must resolve it",
				"error", safeResourceError(now.err), "deadline", c.resourceDeadline(now))
		case now.observedAt == nil:
			log.WarnContext(ctx, "resource is unknown: no state of it was ever confirmed, so it may never have started, and it is probed again until its loop or an operator releases it",
				"error", safeResourceError(now.err))
		default:
			log.WarnContext(ctx, "resource is unknown: its last confirmed state stands, and it is probed again",
				"error", safeResourceError(now.err), "confirmed", now.observedAt)
		}
	}
	return true
}

// advanceResource does the next piece of work on an attempt.
func (c *Client) advanceResource(ctx context.Context, a resourceAttempt) (accepted bool, err error) {
	entered := c.clock.Now() // before the store's clock, so end is never late
	now, err := c.agentClock(ctx, c.db)
	if err != nil {
		return false, err
	}
	if a.desired == resourceRelease {
		return c.releaseResource(ctx, a, now)
	}
	// Every try of a start shares the time the first one was given.
	budget := c.resourceStartTimeout(a)
	if a.firstStartAt != nil {
		budget -= now.Sub(*a.firstStartAt)
	}
	end := entered.Add(budget)
	// A last try cut short would turn a known failure into an unknown one.
	spent := a.firstStartAt != nil && budget < LoopSoon

	if a.status == ResourceRequested && !a.uncertainStart {
		if !spent {
			return c.launchResource(ctx, a, end)
		}
		return c.workResource(ctx, a, c.loopWorker, resourceCallTimeout, false, func(_ context.Context, _ ResourceDriver, claim resourceAttempt) resourceAnswer {
			if budget > 0 { // it fails at its deadline, not before
				return resourceAnswer{status: ResourceRequested, err: ResourceStartRefused, detail: claim.detail, retry: budget}
			}
			return resourceAnswer{status: ResourceStartFailed, err: ResourceStartRefused, detail: claim.detail}
		})
	}

	accepted, missing, err := c.reconcileResource(ctx, a, now, !spent)
	if err != nil || !accepted || missing == nil {
		return accepted, err
	}
	// The next claim succeeds only on the row exactly as this one left it.
	next := *missing
	next.status = ResourceStarting
	next.observationRev++
	return c.launchResource(ctx, next, end)
}

// reconcileResource finds out how an attempt stands that may have an
// instance, using one of the controller's probe slots. missing is the claim
// that found nothing where a replay is safe, if replay allows one.
func (c *Client) reconcileResource(ctx context.Context, a resourceAttempt, now time.Time, replay bool) (accepted bool, missing *resourceAttempt, err error) {
	release, ok := c.takeResourceProbe(ctx, resourceCallTimeout)
	if !ok {
		return false, nil, nil // it stays due
	}
	defer release()
	if len(a.ref) > 0 {
		accepted, err = c.probeResource(ctx, a)
		return accepted, nil, err
	}
	wait := a.unresolvedWait(now)
	accepted, err = c.workResource(ctx, a, c.loopWorker, 2*resourceCallTimeout, false, func(ctx context.Context, d ResourceDriver, claim resourceAttempt) resourceAnswer {
		key := claim.key(c.reg.Service)
		h, found, err := c.findResource(ctx, d, key)
		if err == nil && !found {
			// What this process knows of exactly this try may not have
			// reached the store.
			if late, ok := c.resourceLate.of(claim); ok && late.handle == nil {
				left := c.resourceStartTimeout(claim)
				if claim.firstStartAt != nil {
					left -= now.Sub(*claim.firstStartAt)
				}
				return resourceAnswer{status: ResourceRequested, err: ResourceStartRefused, detail: late.detail, retry: max(min(LoopBackoff(claim.startTries), left), time.Millisecond)}
			} else if ok && verifyResourceHandle(key, *late.handle) == nil {
				h, found = *late.handle, true
			}
		}
		switch {
		case err != nil && abandoned(ctx):
			return unsettled(claim)
		case err != nil:
			return resourceAnswer{status: ResourceUnknown, err: resourceErrorCode(err), uncertain: true, retry: wait}
		case !found && replay && d.ReplaySafe():
			missing = &claim
			return resourceAnswer{status: ResourceStarting, err: claim.err, detail: claim.detail, uncertain: true}
		case !found:
			return resourceAnswer{status: ResourceUnknown, err: ResourceStartUnresolved, uncertain: true, retry: wait}
		}
		return c.observeResource(ctx, d, claim, h)
	})
	return accepted, missing, err
}

// unresolvedWait is when to look again for an instance not found: after as
// long as its start has been unresolved, up to LoopEvery.
func (a resourceAttempt) unresolvedWait(now time.Time) time.Duration {
	since := a.openedAt
	if a.firstStartAt != nil {
		since = *a.firstStartAt
	}
	return min(max(now.Sub(since), LoopBackoffFirst), LoopEvery)
}

// launchResource calls Start once, with the time left until end.
func (c *Client) launchResource(ctx context.Context, a resourceAttempt, end time.Time) (accepted bool, err error) {
	return c.workResource(ctx, a, c.loopWorker, c.clock.Until(end), true, func(ctx context.Context, d ResourceDriver, claim resourceAttempt) resourceAnswer {
		key := claim.key(c.reg.Service)
		h, err := c.startInstance(ctx, d, key, claim.spec)
		if err == nil {
			err = verifyResourceHandle(key, h)
		}
		backoff := LoopBackoff(claim.startTries)
		switch {
		case err == nil && claim.startTries > 1:
			// A replay may answer with an instance that has already ended.
			release, ok := c.takeResourceProbe(ctx, resourceCallTimeout)
			if !ok {
				again := unsettled(claim) // to be found, and probed then
				again.retry = backoff
				return again
			}
			defer release()
			return c.observeResource(ctx, d, claim, h)
		case err == nil:
			return resourceAnswer{status: ResourceRunning, handle: &h, last: &ResourceStatus{State: ResourceRunning}, retry: LoopEvery}
		case resourceErrorCode(err) == ResourceStartRefused && !a.uncertainStart:
			// This proves nothing about an earlier try that is not settled.
			// Due no later than the end of the budget, to report the failure.
			return resourceAnswer{status: ResourceRequested, err: ResourceStartRefused, detail: resourceErrorDetail(err), retry: max(min(backoff, c.clock.Until(end)), time.Millisecond)}
		}
		return resourceAnswer{status: ResourceStarting, err: resourceErrorCode(err), detail: resourceErrorDetail(err), uncertain: true, retry: backoff}
	})
}

// startInstance is Start, traced.
func (c *Client) startInstance(ctx context.Context, d ResourceDriver, key ResourceKey, spec json.RawMessage) (ResourceHandle, error) {
	ctx, call := c.beginResourceCall(ctx, key.Scope.Driver, resourceOpStart, key.Name)
	defer call.end(resourceCallPanicked)
	h, err := d.Start(ctx, key, slices.Clone(spec))
	call.end(resourceCallOutcome(err))
	return h, err
}

// findResource is Find, bounded, with the match verified. A panic is one more
// failed lookup.
func (c *Client) findResource(ctx context.Context, d ResourceDriver, key ResourceKey) (h ResourceHandle, found bool, err error) {
	ctx, cancel := c.clock.WithTimeout(ctx, resourceCallTimeout)
	defer cancel()
	defer func() {
		if r := recover(); r != nil { // the value may hold backend text
			c.log.ErrorContext(ctx, "resource driver panicked", "outside", key.Name, "driver", key.Scope.Driver, "type", fmt.Sprintf("%T", r))
			h, found, err = ResourceHandle{}, false, errors.New("loom: resource lookup panicked")
		}
	}()
	ctx, call := c.beginResourceCall(ctx, key.Scope.Driver, resourceOpFind, key.Name)
	defer call.end(resourceCallPanicked)
	h, found, err = d.Find(ctx, key)
	if outcome := resourceCallOutcome(err); err == nil && !found {
		call.end(resourceCallNotFound)
	} else {
		call.end(outcome)
	}
	if err == nil && found {
		err = verifyResourceHandle(key, h)
	}
	return h, found, err
}

// probeResource observes the instance on record. The caller holds a probe
// slot.
func (c *Client) probeResource(ctx context.Context, a resourceAttempt) (accepted bool, err error) {
	return c.workResource(ctx, a, c.loopWorker, 2*resourceCallTimeout, false, func(ctx context.Context, d ResourceDriver, claim resourceAttempt) resourceAnswer {
		return c.observeResource(ctx, d, claim, ResourceHandle{Key: claim.key(c.reg.Service), Ref: claim.ref})
	})
}

// observeResource says how a verified instance stands. That it exists
// settles its start, even when the probe fails. A failed probe says nothing
// else: the last confirmed observation stays on record.
func (c *Client) observeResource(ctx context.Context, d ResourceDriver, claim resourceAttempt, h ResourceHandle) resourceAnswer {
	call, cancel := c.clock.WithTimeout(ctx, resourceCallTimeout)
	defer cancel()
	status, err := c.resourceAlive(call, d, h)
	last := ResourceRecord{Last: &status}.public().Last
	if err != nil && abandoned(ctx) {
		return unsettled(claim)
	}
	if err != nil || last == nil {
		return resourceAnswer{status: ResourceUnknown, handle: &h, err: ResourceDriverError, retry: c.resourceMisses.again(claim.outside)}
	}
	c.resourceMisses.clear(claim.outside)
	answer := resourceAnswer{status: last.State, handle: &h, last: last}
	if last.State == ResourceRunning {
		answer.retry = LoopEvery
	}
	return answer
}

// resourceAlive is Alive, where a panic is one more failed probe.
func (c *Client) resourceAlive(ctx context.Context, d ResourceDriver, h ResourceHandle) (status ResourceStatus, err error) {
	defer func() {
		if r := recover(); r != nil { // the value may hold backend text
			c.log.ErrorContext(ctx, "resource driver panicked", "outside", h.Key.Name, "driver", h.Key.Scope.Driver, "type", fmt.Sprintf("%T", r))
			err = errors.New("loom: resource probe panicked")
		}
	}()
	ctx, call := c.beginResourceCall(ctx, h.Key.Scope.Driver, resourceOpAlive, h.Key.Name)
	defer call.end(resourceCallPanicked)
	status, err = d.Alive(ctx, h)
	call.end(resourceCallOutcome(err))
	return status, err
}

// abandoned reports that work was canceled, by a shutdown, rather than out
// of time. A call that failed for that reason says nothing of its resource.
func abandoned(ctx context.Context) bool { return errors.Is(ctx.Err(), context.Canceled) }

// unsettled gives a claim up with nothing learned: the attempt stays as it
// is, and is due again.
func unsettled(claim resourceAttempt) resourceAnswer {
	return resourceAnswer{status: claim.status, err: claim.err, detail: claim.detail, uncertain: claim.uncertainStart}
}

func (c *Client) resourceStartTimeout(a resourceAttempt) time.Duration {
	if d := c.resourceDef(a).StartTimeout; d > 0 {
		return d
	}
	return resourceStartTimeout
}

// resourceDef is the attempt's definition, or an empty one if the schema no
// longer declares it.
func (c *Client) resourceDef(a resourceAttempt) ResourceDef {
	for _, aggregate := range c.reg.Aggregates {
		if aggregate.Name != a.instance.aggregate {
			continue
		}
		for _, def := range aggregate.Resources {
			if def.Name == a.name {
				return def
			}
		}
	}
	return ResourceDef{}
}
