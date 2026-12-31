package loom

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"
)

// How the runtime keeps knowing how held instances stand (spec §6.4). Only a
// probe, Alive on the recorded instance, establishes a state. It is made
//
//   - every LoopEvery, for every held attempt, whether or not its loop is
//     parked or its driver watched;
//   - before a look, for an observation older than Config.ResourceFreshness;
//   - at once when something may have happened unseen: a watcher's hint, a
//     subscription that opened, failed or closed, or a runner that took over.
//
// The last of these only makes attempts due. The probe itself always runs
// under a claim, so an observation that was overtaken is refused.

// resourceProbes bounds the probes this controller makes at once, whoever
// asks for them.
const resourceProbes = resourceWorkers

// resourceHintNames is how many attempts of one driver can be hinted at
// before all of the driver's attempts are looked at instead.
const resourceHintNames = 256

var errResourceWatch = errors.New("loom: a resource watcher gave no subscription")

// takeResourceProbe waits for one of the controller's probe slots. It is
// taken before the claim, so that waiting never cuts a probe short.
func (c *Client) takeResourceProbe(ctx context.Context, wait time.Duration) (release func(), ok bool) {
	ctx, cancel := c.clock.WithTimeout(ctx, wait)
	defer cancel()
	select {
	case c.resourceProbe <- struct{}{}:
		return func() { <-c.resourceProbe }, true
	case <-ctx.Done():
		return nil, false
	}
}

// resourceMisses counts each instance's failed probes in a row, to space out
// the next ones. A controller that takes over starts counting afresh.
type resourceMisses struct {
	mu     sync.Mutex
	failed map[string]resourceMiss // by outside name
}

type resourceMiss struct {
	count int
	at    time.Time
}

// again counts a failed probe and answers how long to wait for the next.
func (m *resourceMisses) again(outside string) time.Duration {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()
	// An attempt still unknown is probed every LoopEvery. An older count
	// belongs to one that was released, or that another controller works on.
	maps.DeleteFunc(m.failed, func(_ string, miss resourceMiss) bool { return now.Sub(miss.at) > 5*LoopEvery })
	if m.failed == nil {
		m.failed = map[string]resourceMiss{}
	}
	miss := resourceMiss{count: m.failed[outside].count + 1, at: now}
	m.failed[outside] = miss
	return LoopBackoff(miss.count)
}

func (m *resourceMisses) clear(outside string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.failed, outside)
}

// resourceHints is what may have changed since it was last probed, by driver
// and outside name. The empty name stands for all of a driver's attempts.
type resourceHints struct {
	mu     sync.Mutex
	hinted map[string]map[string]bool
}

func (h *resourceHints) add(driver string, outside ...string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.hinted == nil {
		h.hinted = map[string]map[string]bool{}
	}
	names := h.hinted[driver]
	if names == nil {
		names = map[string]bool{}
		h.hinted[driver] = names
	}
	for _, name := range outside {
		switch {
		case names[""]:
			return
		case name == "" || len(names) >= resourceHintNames:
			clear(names)
			names[""] = true
		default:
			names[name] = true
		}
	}
}

func (h *resourceHints) take() map[string]map[string]bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	taken := h.hinted
	h.hinted = nil
	return taken
}

func (h *resourceHints) pending() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.hinted) > 0
}

func (c *Client) hintResource(driver, outside string) {
	c.resourceHints.add(driver, outside)
	c.nudgeResources()
}

// hastenHintedResources makes the attempts hinted at due. One in work now
// may have been probed before the hint, so its hint is kept for later.
func (c *Client) hastenHintedResources(ctx context.Context) error {
	var failed error
	for driver, names := range c.resourceHints.take() {
		for outside := range names {
			var later []string
			if failed == nil {
				later, failed = c.hastenResources(ctx, driver, outside)
			}
			if failed != nil {
				later = []string{outside}
			}
			if len(later) > 0 {
				c.resourceHints.add(driver, later...)
			}
		}
	}
	return failed
}

// hastenResources makes one attempt of a driver due, or all with an empty
// name, and answers the names it could not yet. A name that is not held, or
// has nothing to observe, is dropped. One to release is made due while its
// start is not settled: the hint may be of its late arrival.
func (c *Client) hastenResources(ctx context.Context, driver, outside string) (later []string, err error) {
	const (
		held = `installation=$1 AND service=$2 AND driver=$3 AND ($4='' OR outside=$4) AND (desired='hold' OR uncertain_start)`
		idle = held + ` AND status IN ('starting', 'running', 'unknown') AND retry_at > clock_timestamp()
			AND (lease_until IS NULL OR lease_until <= clock_timestamp())`
	)
	args := []any{c.resourceInstallation(), c.reg.Service, driver, outside}
	// Read the claims first. One made after this read probes after the hint.
	working, err := c.resourceNames(ctx, held+` AND status<>'released' AND lease_until > clock_timestamp()`, args...)
	if err != nil {
		return nil, err
	}
	// Do not wait for a locked row: a look's settlement locks several, in an
	// order of its own.
	if _, err := c.db.Exec(ctx, `UPDATE loom_resources SET retry_at=NULL WHERE installation=$1 AND service=$2 AND driver=$3
		AND outside IN (SELECT outside FROM loom_resources WHERE `+idle+` FOR UPDATE SKIP LOCKED)`, args...); err != nil {
		return nil, err
	}
	locked, err := c.resourceNames(ctx, idle, args...)
	return append(working, locked...), err
}

func (c *Client) resourceNames(ctx context.Context, where string, args ...any) ([]string, error) {
	rows, err := c.db.Query(ctx, `SELECT outside FROM loom_resources WHERE `+where, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		names = append(names, name)
	}
	return names, rows.Err()
}

// observeResources begins this controller's turn at the service's resources:
// it has every held attempt probed, and subscribes to each driver that can
// be watched. It also sweeps for orphans (resource_sweep.go). All of it ends
// with ctx, or when stop is called.
func (c *Client) observeResources(ctx context.Context, watchers *sync.WaitGroup) (stop func()) {
	ctx, stop = context.WithCancel(ctx)
	for name, driver := range c.resourceDrivers {
		c.resourceHints.add(name, "")
		if w, ok := driver.(ResourceWatcher); ok {
			watchers.Add(1)
			c.goClocked(ctx, "resource watcher", func(ctx context.Context) {
				defer watchers.Done()
				c.watchResources(ctx, name, w)
			})
		}
	}
	watchers.Add(1)
	c.goClocked(ctx, "resource sweep", func(ctx context.Context) {
		defer watchers.Done()
		c.sweepResources(ctx)
	})
	return stop
}

// watchResources keeps one subscription to a driver's scope until ctx ends.
// Whatever happened while there was none is found by probing: when the
// subscription is lost, at each failure to get another, and once there is
// one. The tries back off to one every LoopEvery.
func (c *Client) watchResources(ctx context.Context, driver string, w ResourceWatcher) {
	for tries := 1; ; tries++ {
		began := c.clock.Now()
		err := c.followResources(ctx, driver, w)
		if ctx.Err() != nil {
			return
		}
		if c.clock.Since(began) > LoopEvery {
			tries = 1
		}
		wait := LoopBackoff(tries)
		// The driver's own error may hold backend text.
		c.log.WarnContext(ctx, "resource watcher disconnected: its resources are polled until it is back",
			"driver", driver, "error", resourceErrorCode(err), "retry_in", wait)
		c.hintResource(driver, "")
		t := c.clock.NewTimer(ctx, wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C():
		}
	}
}

// followResources subscribes once and passes on hints until the subscription
// ends. It always answers an error unless ctx ended.
func (c *Client) followResources(ctx context.Context, driver string, w ResourceWatcher) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("%w: panicked with %T", errResourceWatch, r)
		}
	}()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	// The subscription lives as long as its context, so bound only the call.
	late := c.clock.AfterFunc(ctx, resourceCallTimeout, cancel)
	scope := c.resourceScope(driver)
	watching, call := c.beginResourceCall(ctx, driver, resourceOpWatch, "")
	defer call.end(resourceCallPanicked)
	events, err := w.Watch(watching, scope)
	call.end(resourceCallOutcome(err))
	if !late() || err != nil || events == nil {
		return errors.Join(errResourceWatch, err)
	}
	c.hintResource(driver, "")
	for {
		goesOn := c.clock.Waits(ctx)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case h, open := <-events:
			goesOn() // to the next hint, or to the wait before another try
			if !open {
				return errResourceWatch
			}
			if h.Key.Scope == scope && h.Key.Name != "" {
				c.hintResource(driver, h.Key.Name)
			}
		}
	}
}

// refreshLookResources probes the instance's running resources whose last
// observation is older than Config.ResourceFreshness, before a look is told
// of them. Any controller with a runner does so for its own looks, leader or
// not: the claim keeps it apart from the leader. The look does not wait
// longer than LoopSoon. A probe that takes longer goes on without it, and
// wakes the loop if it finds a change. An unknown resource is left to its
// backoff.
func (c *Client) refreshLookResources(ctx context.Context, in loopInstance) error {
	if !c.runsResources() {
		return nil
	}
	stale, err := c.queryResourceAttempts(ctx, c.db, resourceInstanceIs+` AND desired='hold' AND status='running'
		AND (lease_until IS NULL OR lease_until <= clock_timestamp())
		AND (observed_at IS NULL OR observed_at <= clock_timestamp() - $6 * interval '1 microsecond') ORDER BY seq`,
		c.resourceInstanceArgs(in, c.resourceFreshness.Microseconds())...)
	if err != nil {
		return err
	}
	stale = slices.DeleteFunc(stale, func(a resourceAttempt) bool { return c.resourceDrivers[a.driver] == nil })
	if len(stale) == 0 {
		return nil
	}
	b, err := c.readResourceBinding(ctx, c.db, "")
	if err != nil || b == nil {
		return err
	}
	stale = slices.DeleteFunc(stale, func(a resourceAttempt) bool { return !b.Trusts(a.driver) })
	if len(stale) == 0 {
		return nil
	}
	wait, cancel := c.clock.WithTimeout(ctx, LoopSoon)
	defer cancel()
	var probes sync.WaitGroup
	for _, a := range stale {
		release, ok := c.takeResourceProbe(wait, LoopSoon)
		if !ok {
			break
		}
		tag, err := c.db.Exec(ctx, `UPDATE loom_resources SET retry_at=NULL WHERE `+resourceAttemptIs+` AND observation_rev=$9
			AND desired='hold' AND (lease_until IS NULL OR lease_until <= clock_timestamp())`, c.resourceAttemptArgs(a, a.observationRev)...)
		if err != nil || tag.RowsAffected() == 0 {
			release()
			if err != nil {
				return err
			}
			continue
		}
		probes.Add(1)
		c.resourceRefreshes.Add(1)
		c.goClocked(ctx, "resource probe", func(ctx context.Context) {
			defer c.resourceRefreshes.Done()
			defer probes.Done()
			defer release()
			c.workDueResource(ctx, a, c.probeResource)
			if c.resourceHints.pending() {
				c.nudgeResources() // a hint may have waited for this probe
			}
		})
	}
	settled := make(chan struct{})
	c.goWork(ctx, "resource probes", func(context.Context) { probes.Wait(); close(settled) })
	select {
	case <-settled:
	case <-wait.Done():
	}
	return nil
}
