package loom

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
)

// A build may meet attempts it knows nothing of: its schema no longer declares
// their resource, or it does not register their driver. The store decides
// whether a loop still holds something, and never the schema:
//
//   - an attempt whose driver is registered is worked on like any other. What
//     its definition said is gone, so it gets the default timeouts;
//   - one whose driver is not registered cannot be worked on. A client with
//     Config.ResourceRunner refuses to start. Others log it and go on, and
//     each says so again while it lasts, because such an attempt can also
//     appear later, from an older build;
//   - neither lets its loop end.
//
// A service that never had resources pays for this with one question when it
// starts and one at each LookDone, and with none per look or tick.

// resourceUnattended is how long nobody has probed a held attempt whose
// driver is not registered before its loop is told that its state is unknown.
// Where another client does work on it, it is probed every LoopEvery.
const resourceUnattended = 3 * LoopEvery

// resourceReportEvery is how often attempts nobody can work on are logged
// again while nothing about them changes.
const resourceReportEvery = 10 * LoopEvery

// usesResources reports that the service has resources, by its schema or by
// what its store was found to hold. It asks the store nothing.
func (c *Client) usesResources() bool {
	return c.resourcesStored.Load() != nil || c.declaresResources()
}

// resourceInstallation is the installation whose attempts are read. A build
// without drivers may not know its Config.ResourceInstallationID any more, so
// it believes the store's binding.
func (c *Client) resourceInstallation() uuid.UUID {
	if len(c.resourceDrivers) == 0 {
		if id := c.resourcesStored.Load(); id != nil {
			return *id
		}
	}
	return c.resourceInstallationID
}

// findStoredResources asks the store whether the service was ever bound to a
// resource installation, and answers what it knows from then on. No attempt
// can be opened without a binding, and nothing removes one. A store without
// the tables holds nothing.
func (c *Client) findStoredResources(ctx context.Context, q querier, lock string) (found bool, err error) {
	if kept, err := resourcesKept(ctx, q); err != nil || !kept {
		return false, err
	}
	b, err := c.readResourceBinding(ctx, q, lock)
	if err != nil || b == nil {
		return false, err
	}
	if c.resourcesStored.CompareAndSwap(nil, &b.InstallationID) {
		if start := c.startResourcesLate.Swap(nil); start != nil {
			(*start)()
		}
	}
	return true, nil
}

// readableResources reports whether there is anything to read, for an
// operator's view. It finds the installation if the build does not know it.
func (c *Client) readableResources(ctx context.Context) (bool, error) {
	if len(c.resourceDrivers) == 0 {
		return c.findStoredResources(ctx, c.db, "")
	}
	return resourcesKept(ctx, c.db)
}

// holdsResources reports that the instance has unreleased attempts, whatever
// the schema declares. It is asked at a LookDone, in its transaction. The
// binding stays locked, which keeps an adoption out until that commits. Only
// a look opens attempts otherwise, and this one has the loop's claim.
func (c *Client) holdsResources(ctx context.Context, tx Tx, in loopInstance) (held bool, err error) {
	if found, err := c.findStoredResources(ctx, tx, " FOR SHARE"); err != nil || !found {
		return false, err
	}
	// Whatever installation: one that is not this client's fails the look.
	err = tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM loom_resources
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND status<>'released')`,
		c.reg.Service, in.aggregate, in.namespace, in.id).Scan(&held)
	return held, err
}

// heldByDriver is how many attempts not released each driver has.
type heldByDriver map[string]int

func (c *Client) resourcesHeldByDriver(ctx context.Context, q querier) (heldByDriver, error) {
	return c.countByDriver(ctx, q, `SELECT driver, count(*) FROM loom_resources WHERE installation=$1 AND service=$2 AND status<>'released' GROUP BY driver`,
		c.resourceInstallation(), c.reg.Service)
}

// countByDriver reads rows of a driver and a number.
func (c *Client) countByDriver(ctx context.Context, q querier, query string, args ...any) (heldByDriver, error) {
	rows, err := q.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	held := heldByDriver{}
	for rows.Next() {
		var driver string
		var n int
		if err := rows.Scan(&driver, &n); err != nil {
			return nil, err
		}
		held[driver] = n
	}
	return held, rows.Err()
}

// unregistered leaves those whose driver this client does not have.
func (c *Client) unregistered(held heldByDriver) heldByDriver {
	left := heldByDriver{}
	for driver, n := range held {
		if c.resourceDrivers[driver] == nil {
			left[driver] = n
		}
	}
	return left
}

// String is what an operator has to register: every driver and its attempts.
func (h heldByDriver) String() string {
	var said []string
	for driver, n := range h {
		text := fmt.Sprintf("driver %q holds %d attempts", driver, n)
		if n == 1 {
			text = strings.TrimSuffix(text, "s")
		}
		said = append(said, text)
	}
	slices.Sort(said)
	return strings.Join(said, ", ")
}

const unregisteredHint = "register each under that name in Config.ResourceDrivers, with Config.ResourceInstallationID, until they are released"

func (h heldByDriver) err(as error) error {
	return fmt.Errorf("%w: %s and is not registered: %s", as, h, unregisteredHint)
}

var errResourceDrivers = errors.New("loom: a client with Config.ResourceRunner cannot work on every resource in the store")

// refuseUnregisteredDrivers is Client.Start's check that somebody can work on
// what the store holds. A runner that cannot does not start. Any other client
// may be one of several builds, so it only says so.
func (c *Client) refuseUnregisteredDrivers(ctx context.Context, held heldByDriver) error {
	missing := c.unregistered(held)
	if len(missing) == 0 {
		return nil
	}
	if c.resourceRunnerAsked {
		return missing.err(errResourceDrivers)
	}
	c.reportUnregistered(ctx, missing)
	return nil
}

func (c *Client) reportUnregistered(ctx context.Context, missing heldByDriver) {
	c.log.ErrorContext(ctx, "resources are held by drivers this client does not register: here nobody probes or stops them, and their loops cannot end",
		"held", missing.String(), "remedy", unregisteredHint)
}

// startResources runs what a client of a service with resources runs, until
// ctx ends. The channel it answers closes once no driver call is left
// running. It is nil if this client makes none.
func (c *Client) startResources(ctx context.Context, poll time.Duration, stands bool, reported heldByDriver) <-chan struct{} {
	done := c.startResourceRunner(ctx)
	if c.electsResourceRunner() {
		c.clock.Go(ctx, func(ctx context.Context) { c.runElection(ctx, c.resourceLead(), poll) })
	}
	if !c.resourceRunner && len(c.resourceDrivers) > 0 {
		c.clock.Go(ctx, func(ctx context.Context) { c.watchUnworkedResources(ctx, stands) })
	}
	c.clock.Go(ctx, func(ctx context.Context) { c.watchUnregisteredResources(ctx, stands, reported) })
	return done
}

// startResourcesOnce is startResources for a client whose service has no
// resources as far as it knows. It runs if the client learns otherwise,
// from a loop that ends or when a newer generation has gone.
func (c *Client) startResourcesOnce(ctx context.Context, poll time.Duration, stands bool) {
	start := func() {
		if ctx.Err() != nil {
			return
		}
		if c.resourceRunner && c.localResources() {
			c.log.ErrorContext(ctx, "the store holds resources that another build opened since this client started: restart it, so that it can take the controller lock and work on them")
			return
		}
		c.startResources(ctx, poll, stands, nil)
	}
	c.startResourcesLate.Store(&start)
	if c.usesResources() { // found meanwhile
		if start := c.startResourcesLate.Swap(nil); start != nil {
			(*start)()
		}
	}
}

// watchUnregisteredResources looks every LoopEvery for attempts whose driver
// this client does not have. Start has reported those there were. It logs new
// ones at once, and all of them again every resourceReportEvery. It also has
// the loops told that nobody knows how such an attempt stands. The client
// that leads the resource work does this, and where that is not this
// client's business, the one that leads the processes. The same turn looks for
// attempts that no loop will release (resource_loopless.go).
func (c *Client) watchUnregisteredResources(ctx context.Context, elected bool, reported heldByDriver) {
	t := c.clock.NewTicker(ctx, LoopEvery)
	defer t.Stop()
	said := unregisteredReport{reported, c.clock.Now()}
	var loopless looplessReport
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C():
		}
		if c.resourceRunner && !c.leadsResources() || !c.resourceRunner && (!c.newest() || elected && !c.leading()) {
			continue
		}
		if err := c.checkUnregisteredResources(ctx, &said); err != nil && ctx.Err() == nil {
			c.log.WarnContext(ctx, "looking for resources whose driver is not registered", "error", err)
		}
		if err := c.checkLooplessResources(ctx, &loopless); err != nil && ctx.Err() == nil {
			c.log.WarnContext(ctx, "looking for held resources without a loop", "error", err)
		}
	}
}

// unregisteredReport is what was last logged of them, and when.
type unregisteredReport struct {
	held heldByDriver
	at   time.Time
}

// checkUnregisteredResources is one turn of watchUnregisteredResources. It
// logs first: nothing that keeps the loops from being told may silence that.
func (c *Client) checkUnregisteredResources(ctx context.Context, said *unregisteredReport) error {
	held, err := c.resourcesHeldByDriver(ctx, c.db)
	if err != nil {
		return err
	}
	missing := c.unregistered(held)
	news := false
	for driver := range missing {
		news = news || said.held[driver] == 0
	}
	now := c.clock.Now()
	switch {
	case len(missing) == 0 && len(said.held) > 0:
		c.log.InfoContext(ctx, "every resource not released has a registered driver again")
		said.held = nil
	case news || len(missing) > 0 && now.Sub(said.at) >= resourceReportEvery:
		c.reportUnregistered(ctx, missing)
		*said = unregisteredReport{missing, now}
	}
	return c.doubtUnattendedResources(ctx, missing)
}

// doubtUnattendedResources makes held attempts unknown that are on record as
// starting or running while nobody can look at them. Their loops hear it
// once, in a note, and in every look's record from then on. An attempt that
// some other client probes is not touched. Once its driver is registered
// again it is probed like any unknown one, and its loop hears "recovered".
//
// A quarantined store keeps every attempt as it is until an operator trusts
// it, and TrustResources needs the driver as well. Each attempt is visited at
// most once in a call, whether or not it could be changed: one that was
// claimed or changed meanwhile is for the next turn.
func (c *Client) doubtUnattendedResources(ctx context.Context, missing heldByDriver) error {
	if len(missing) == 0 {
		return nil
	}
	if b, err := c.readResourceBinding(ctx, c.db, ""); err != nil || b == nil || !b.Trusted {
		return err
	}
	const batch = 100
	for driver := range missing {
		for after, more := "", true; more; {
			// A retry_at beyond LoopEvery is from before the store's clock
			// stepped back (boundResourceTimes).
			lost, err := c.queryResourceAttempts(ctx, c.db, `installation=$1 AND service=$2 AND driver=$3 AND desired='hold' AND status IN ('starting', 'running')
				AND (lease_until IS NULL OR lease_until <= clock_timestamp())
				AND (retry_at IS NULL OR retry_at <= clock_timestamp() OR retry_at > clock_timestamp() + $5 * interval '1 microsecond')
				AND coalesce(observed_at, first_start_at, opened_at) <= clock_timestamp() - $4 * interval '1 microsecond'
				AND outside > $6 ORDER BY outside LIMIT $7`,
				c.resourceInstallation(), c.reg.Service, driver, resourceUnattended.Microseconds(), LoopEvery.Microseconds(), after, batch)
			if err != nil {
				return err
			}
			for _, a := range lost {
				if err := c.doubtResource(ctx, a); err != nil {
					return err
				}
				after = a.outside
			}
			more = len(lost) == batch
		}
	}
	return nil
}

func (c *Client) doubtResource(ctx context.Context, a resourceAttempt) error {
	told := false
	err := c.inTx(ctx, func(tx Tx) error {
		b, err := c.readResourceBinding(ctx, tx, " FOR SHARE")
		if err != nil || b == nil || !b.Trusted {
			return err
		}
		tag, err := tx.Exec(ctx, `UPDATE loom_resources SET status='unknown', error=$9, observation_rev=observation_rev+1
			WHERE `+resourceAttemptIs+` AND claim_epoch=$10 AND observation_rev=$11 AND desired='hold' AND status=$12
			AND (lease_until IS NULL OR lease_until <= clock_timestamp())`,
			c.resourceAttemptArgs(a, ResourceDriverMissing, a.claimEpoch, a.observationRev, a.status)...)
		if err != nil || tag.RowsAffected() == 0 {
			return err
		}
		if _, err := c.addResourceNote(ctx, tx, a, ResourceNote{What: ResourceUnknown, Error: ResourceDriverMissing}); err != nil {
			return err
		}
		told = true
		return c.noteLoopAnswer(ctx, tx, a.instance.aggregate, a.instance.namespace, a.instance.id)
	})
	if err == nil && told {
		c.countResourceTransition(ctx, a.driver, ResourceUnknown)
	}
	return err
}

// findResourcesAtStart has Client.Start learn what the store holds, by
// driver, before it decides what this client needs. A build whose schema has
// no resources asks whether the service ever had any.
func (c *Client) findResourcesAtStart(ctx context.Context) (heldByDriver, error) {
	if !c.declaresResources() {
		if found, err := c.findStoredResources(ctx, c.db, ""); err != nil || !found {
			return nil, err
		}
	} else if b, err := c.readResourceBinding(ctx, c.db, ""); err != nil || b == nil {
		return nil, nil // checkStoredResourceBinding says why, after the configuration is checked
	}
	held, err := c.resourcesHeldByDriver(ctx, c.db)
	if err == nil {
		c.resourcesLeft.Store(&held)
	}
	return held, err
}
