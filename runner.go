package loom

import (
	"context"
	"errors"
	"slices"
	"time"
)

// Runners are the async half of the runtime.
//
// Projections and processes subscribed to LOCAL events are checkpointed
// catch-up readers over the service's slice of the global sequence — no bus
// involved, rebuildable by resetting the checkpoint. This kills the old
// world's publish-to-your-own-bus hack for async self-handling. Both are
// elected, so a scaled-out deployment runs one of each at a time: a
// projection step by a transaction-scoped advisory lock (its folds and
// checkpoint are one transaction anyway); the local-event processes by a
// per-service leader holding a session-scoped one (election.go), since a
// reaction is a long external call that must not pin a connection.
//
// Processes subscribed to FOREIGN events consume the bus, dedup on the
// (service, process, envelope) key, and park to dead letters after
// exhausting retries — nothing is ever silently dropped.

const (
	logBatch       = 200
	processRetries = 3
)

// ErrStarted means Start is in progress or has already succeeded on this client.
var ErrStarted = errors.New("loom: client start in progress or already started")

// Start launches the relay and every runner after initialization succeeds.
// Safe on every instance: advisory locks elect active workers per service.
// Call once per client with an application-lifetime context, not a request
// context. Close stops the work and says when it has ended. Canceling that
// context stops it as well, without a word. Use a new client to restart. A
// Start that is under way when Close is called returns ErrClosed.
// On PostgreSQL it refuses a pool whose MaxConns is too small for what this
// client keeps and works with, and names the least that is enough.
func (c *Client) Start(ctx context.Context, poll time.Duration) (err error) {
	// Counted, so a Close meanwhile waits for what this launches.
	ctx, _, err = c.enter(ctx, "start")
	if err != nil {
		return err
	}
	// Last of all: if Close overtook a Start that launched everything, that
	// work and the controller lock are Close's to end, as after any Start.
	defer func() { err = c.work.leaveStart(err) }()
	if c.isolated != nil {
		return errors.New("loom: a replay client is not started: its replay runs it")
	}
	if c.stepped {
		return errors.New("loom: a loomtest stepper's client is polled by its caller: do not start it")
	}
	if !c.started.CompareAndSwap(false, true) {
		return ErrStarted
	}
	defer func() {
		if err != nil {
			c.started.Store(false)
		}
	}()
	// Subscriptions may partially register before a later one fails. Cancel
	// their lifetime on failure, even when the caller's context stays alive.
	ctx, cancel := c.untilClose(ctx)
	defer func() {
		if err != nil {
			cancel()
		}
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	// SQLite is single-process and must reject deploy generations before
	// any initialization or worker can run.
	if err := c.refuseMultiInstanceSQLite(); err != nil {
		return err
	}
	// The schema alone can call for the controller lock, and a configuration
	// without it is refused before any query. So can what the store holds.
	var resourceLock *resourceLock
	defer func() {
		if err != nil && resourceLock != nil {
			_ = resourceLock.Close()
		}
	}()
	if resourceLock, err = c.lockLocalResources(); err != nil {
		return err
	}
	held, err := c.findResourcesAtStart(ctx)
	if err != nil {
		return err
	}
	if resourceLock == nil {
		if resourceLock, err = c.lockLocalResources(); err != nil {
			return err
		}
	}
	if err := c.checkStoredResourceBinding(ctx); err != nil {
		return err
	}
	openLocal, openForeign, err := c.findOpenDeliveries(ctx)
	if err != nil {
		return err
	}
	// the watchdog runs on the lease holder: a service watched for its
	// dead letters or lag stands for the lease even with no local process,
	// and so does one with deliveries that a build before it began
	steps := slices.ContainsFunc(c.reg.Processes, func(p *ReactorDef) bool {
		local, _ := c.splitSubscriptions(p)
		return len(local) > 0
	})
	stands := c.watching() || openLocal || steps
	c.resourcesBarred = c.resourceRunner && !c.usesResources() && c.registersLocalDriver()
	plan, err := c.planPool(ctx, stands)
	if err != nil {
		return err
	}
	c.shares = plan.open()
	if err := c.refuseUnregisteredDrivers(ctx, held); err != nil {
		return err
	}
	if poll <= 0 {
		poll = 5 * time.Second
	}
	// a build older than an event type the store holds starts nothing: it
	// could not decode what its runners would read (floor.go)
	if err := c.checkFloor(ctx); err != nil {
		return err
	}
	if err := c.keepVersionFloor(ctx); err != nil {
		return err
	}

	// The fan-out reader starts at the current head; anything older is
	// served to lagging runners by their direct-read fallback.
	head, err := c.maxLogSeq(ctx)
	if err != nil {
		return err
	}
	initialized := make(chan struct{})
	if err := c.subscribeProjectionInbox(ctx, initialized); err != nil {
		return err
	}
	for _, p := range c.reg.Processes {
		local, foreign := c.splitSubscriptions(p)
		if len(local) > 0 {
			if err := c.seedProcessCheckpoint(ctx, p, head); err != nil {
				return err
			}
		}
		if len(foreign) > 0 || contains(openForeign, p.Name) {
			if err := c.subscribeForeignWhenReady(ctx, p, foreign, initialized); err != nil {
				return err
			}
		}
	}
	for _, name := range openForeign {
		// a process that is gone: what the bus still owes it is held
		if c.process(name) == nil && c.holdsRemovedLoops() {
			if err := c.subscribeForeignWhenReady(ctx, &ReactorDef{Name: name}, nil, initialized); err != nil {
				return err
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	c.setBeatReady(make(chan struct{}))
	c.beatNudge = make(chan struct{}, 1)
	c.mayClaim.Store(true)
	close(initialized) // publish worker state only after initialization succeeds
	// the work a build's code decides — timers, batches, projections,
	// the relay's publishing — waits for the instance's first beat: one
	// superseded by a newer generation learns so before it does any of
	// it (instances.go). The channels exist before anything that reads
	// them starts: a relay started first read a nil beaten as "no beat
	// to wait for", and raced with its write.
	c.StartRelay(ctx, poll)
	c.goWork(ctx, "instance beat", func(ctx context.Context) { c.runInstances(ctx, poll, c.beatReady()) })
	c.startTimerRunner(ctx, poll, plan.timers)
	c.startBatchRunner(ctx, poll)
	loopDone := c.startLoopRunner(ctx)
	var resourcesDone <-chan struct{}
	if c.resourcesDisabled {
		// others work on them, watch them and report them
	} else if c.usesResources() {
		resourcesDone = c.startResources(ctx, poll, stands, c.unregistered(held), false)
	} else {
		c.startResourcesOnce(ctx, poll, stands)
	}
	if resourceLock != nil {
		c.work.keepLock(ctx, resourceLock, loopDone, resourcesDone)
	}
	if c.pool != nil {
		c.goWork(ctx, "listener", c.listenLoop)
	}

	c.fan.setHead(head)
	c.goWork(ctx, "log reader", func(ctx context.Context) { c.runReader(ctx, poll) })
	if c.hasRetainedSeries() {
		c.goWork(ctx, "series maintenance", func(ctx context.Context) { c.runSeriesMaintenance(ctx, time.Hour) })
	}
	if c.hasRetention() {
		c.goWork(ctx, "retention", func(ctx context.Context) { c.runRetention(ctx, retentionSweepEvery) })
	}

	for _, p := range c.reg.Projections {
		runner := "projection:" + p.Name
		rw := c.fan.register(runner, p.Events)
		pos := c.track(newRunnerPos(runner, rw))
		c.goWork(ctx, runner, func(ctx context.Context) { c.runLogLoop(ctx, runner, poll, rw, c.projectionStep(p, pos)) })
	}
	for _, p := range c.reg.Processes {
		local, _ := c.splitSubscriptions(p)
		if len(local) > 0 {
			runner := "process:" + p.Name
			rw := c.fan.register(runner, local)
			pos := c.track(newRunnerPos(runner, rw))
			c.goWork(ctx, runner, func(ctx context.Context) { c.runLogLoop(ctx, runner, poll, rw, c.processStep(p, local, pos)) })
		}
	}
	// the positions runners reach by passing events they do not
	// subscribe to are written for all of them at once (runner_checkpoint_flush.go)
	c.goClocked(ctx, "checkpoints", c.runCheckpointFlusher)
	if stands {
		if !steps {
			c.goWork(ctx, "open deliveries", func(ctx context.Context) { c.runOpenDeliveries(ctx, poll) })
		}
		c.goClocked(ctx, "process lease", func(ctx context.Context) { c.runElection(ctx, c.processLead(), poll) })
	}
	if c.watching() {
		c.goWork(ctx, "watchdog", func(ctx context.Context) { c.runWatchdog(ctx, poll) })
	}
	return nil
}

// hasRetainedSeries reports whether any series expires its rows; only
// then does the runner carry a maintenance loop.
func (c *Client) hasRetainedSeries() bool {
	for _, ss := range c.series {
		if c.seriesRetentionSeconds(ss.def) > 0 {
			return true
		}
	}
	return false
}

// runSeriesMaintenance keeps @retain series' day partitions created
// ahead and expires what is past retention (MaintainSeries). Every instance runs it — the work is
// idempotent (CREATE/DROP IF EXISTS), so two runners crossing is
// harmless — and a failure just logs and waits for the next tick.
func (c *Client) runSeriesMaintenance(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		if err := c.maintainSeries(ctx); err != nil && ctx.Err() == nil {
			c.log.ErrorContext(ctx, "series maintenance failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
