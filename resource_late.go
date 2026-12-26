package loom

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// A client whose schema has no resources asks at Start whether its service ever
// had any, and runs nothing for them if not. A newer build may open some while
// it runs, and be taken back. So such a client goes on asking, once every
// LoopEvery, until it finds a binding. From then on it is as one that knew at
// Start: startResources runs, and usesResources is true.
//
// That costs one statement a minute, by the primary key of a table with one
// row for each service, or a look into the catalog on a store without the
// tables. The goroutine that writes the checkpoints asks. Every client has it,
// also one without a loop, and nothing else is started or asked before
// something is found.

// resourceQuestion is asked by one goroutine. Its ticks are on the clock of the
// resource work, so that goroutine has to run on it.
type resourceQuestion struct {
	c      *Client
	t      runnerTicks // nil once nothing is left to ask
	failed logLimiter
}

func (c *Client) newResourceQuestion(ctx context.Context) *resourceQuestion {
	q := &resourceQuestion{c: c, failed: logLimiter{every: resourceReportEvery}}
	if !c.usesResources() {
		q.t = c.clock.NewTicker(ctx, LoopEvery)
	}
	return q
}

// due receives when it is time to ask. It is nil, and so never does, once the
// client knows, whoever found out.
func (q *resourceQuestion) due(ctx context.Context) <-chan time.Time {
	if q.t != nil && q.c.usesResources() {
		q.stop()
	}
	if q.t == nil {
		q.c.clock.Idle(ctx)
		return nil
	}
	return q.t.C()
}

func (q *resourceQuestion) stop() {
	if q.t != nil {
		q.t.Stop()
		q.t = nil
	}
}

const resourceQuestionFailed = "looking for held resources that another build may have opened failed: it is tried again"

// ask asks once. A failure costs no more than the wait for the next time.
func (q *resourceQuestion) ask(ctx context.Context) {
	look, cancel := context.WithTimeout(ctx, instanceBeatTimeout)
	defer cancel()
	if _, err := q.c.findStoredResources(look, q.c.db, ""); err != nil && ctx.Err() == nil {
		if n, ok := q.failed.allow(q.c.clock.Now()); ok {
			q.c.log.WarnContext(ctx, resourceQuestionFailed, "error", err, "failures", n)
		}
	}
}

// startResourcesOnce is startResources for a client whose service has no
// resources as far as it knows. It runs once the client learns otherwise: from
// its own question, from a loop that ends, when a newer generation has gone, or
// from an operator's read.
func (c *Client) startResourcesOnce(ctx context.Context, poll time.Duration, stands bool) {
	// Whoever finds the binding may be in a transaction, so it only starts this.
	start := func() {
		if ctx.Err() != nil {
			return
		}
		// An operator's read may come here while the client is closed.
		if ctx, leave, err := c.enter(ctx, "resource watch"); err == nil {
			c.clock.Go(ctx, func(ctx context.Context) {
				defer leave()
				c.learnResources(ctx, poll, stands)
			})
		}
	}
	c.startResourcesLate.Store(&start)
	if c.usesResources() { // found meanwhile
		if start := c.startResourcesLate.Swap(nil); start != nil {
			(*start)()
		}
	}
}

// learnResources does what is left of Start for a client that has just learned
// that its service has resources. What Start would refuse is logged instead,
// for as long as it lasts: a client that runs is not stopped for it.
func (c *Client) learnResources(ctx context.Context, poll time.Duration, stands bool) {
	for tries := 1; ; tries++ {
		err := c.checkStoredResourceBinding(ctx)
		if err == nil {
			var held heldByDriver
			if held, err = c.resourcesHeldByDriver(ctx, c.db); err == nil {
				c.resourcesLeft.Store(&held)
				break
			}
		}
		if ctx.Err() != nil {
			return
		}
		wait := LoopBackoff(tries)
		if errors.Is(err, errResourceInstallationMismatch) || errors.Is(err, errResourceHostMismatch) {
			wait = resourceReportEvery
			c.log.ErrorContext(ctx, "this store has held resources since this client started, and its configuration does not fit them: it neither works on them nor reports how they stand", "error", err)
		} else {
			c.log.WarnContext(ctx, "reading the held resources that another build opened failed: it is tried again", "error", err, "retry_in", wait)
		}
		t := c.clock.NewTimer(ctx, wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C():
		}
	}
	if c.resourcesBarred {
		c.log.ErrorContext(ctx, "this store has held resources since this client started: restart it, so that it can take the controller lock for its local driver. Until then it works on none of them")
	}
	c.startResources(ctx, poll, stands, nil, true)
}

// registersLocalDriver reports that any driver is tied to this host, whether or
// not it is in use.
func (c *Client) registersLocalDriver() bool {
	for _, driver := range c.resourceDrivers {
		if driver.Local() {
			return true
		}
	}
	return false
}

// runsResources reports that this client may call the drivers. One with a local
// driver that learned of resources only after Start has no controller lock, so
// it may not, and is as one without Config.ResourceRunner.
func (c *Client) runsResources() bool { return c.resourceRunner && !c.resourcesBarred }

// refuseSmallPool is Client.Start's check that a client with the resource
// runner has a connection left to work with, beside those it keeps for as long
// as it runs or leads. Without one everything in it waits for ever, and nothing
// says so. A client that may find resources later counts the lease for them.
func (c *Client) refuseSmallPool(stands bool) error {
	if c.pool == nil || !c.resourceRunner {
		return nil
	}
	keeps, what := 1, "one to LISTEN"
	if stands {
		keeps++
		what += ", one for the process lease"
	}
	if c.runsResources() && !c.localResources() {
		keeps++
		what += ", one for the resource lease"
	}
	if have := int(c.pool.Config().MaxConns); have <= keeps {
		return fmt.Errorf("loom: a client with Config.ResourceRunner may keep %d connections of its pool (%s) and needs one more to work with: MaxConns is %d, set it to at least %d",
			keeps, what, have, keeps+1)
	}
	return nil
}
