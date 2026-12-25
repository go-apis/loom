package loom

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"
)

// An attempt that is held is released by its loop, or by an operator. It can
// lose its loop: a build renames or removes the aggregate, or its @loop, or a
// client on a Loom from before held resources says LookDone and deletes the
// loop's row. The instance then runs on, probed and well, for ever. So the
// watch for unregistered drivers looks for such attempts as well, on the same
// tick, and says so. Nothing is released for it: the registry is only this
// build's, and another may still have the loop.
//
// The question is asked in one statement, of the attempts and the loops as they
// stand together. A loop's row is there before its first look can open an
// attempt, and goes in the transaction that releases the last one, so a loop
// that begins or ends is never seen without its row. A look, a parked loop and
// one that waits, for its parent too, keep the row. An attempt that is to be
// released already is not asked about: the runner does that without a loop.

// looplessNamed is how many attempts one report names.
const looplessNamed = 10

// looplessResource is a held attempt that no loop will release.
type looplessResource struct {
	in            loopInstance
	name, outside string
	attempt       int
	row           bool // its loop has a row, so only this registry lacks the loop
}

// looplessResourcesAre selects such attempts among loom_resources r.
func (c *Client) looplessResourcesAre() (where string, args []any) {
	args = []any{c.resourceInstallation(), c.reg.Service}
	var loops []string
	for _, a := range c.reg.Aggregates {
		if a.Look != nil {
			args = append(args, a.Name)
			loops = append(loops, fmt.Sprintf("$%d", len(args)))
		}
	}
	where = `r.installation=$1 AND r.service=$2 AND r.desired='hold' AND r.status<>'released'`
	if len(loops) > 0 {
		where += ` AND (r.aggregate_type NOT IN (` + strings.Join(loops, ", ") + `) OR NOT ` + resourceLoopRow + `)`
	}
	return where, args
}

const resourceLoopRow = `EXISTS (SELECT 1 FROM loom_loop_due d WHERE d.service=r.service AND d.aggregate_type=r.aggregate_type
	AND d.namespace=r.namespace AND d.aggregate_id=r.aggregate_id)`

// looplessResources reads them, of one instance if only is set, the oldest
// first.
func (c *Client) looplessResources(ctx context.Context, only *loopInstance) (all []looplessResource, err error) {
	where, args := c.looplessResourcesAre()
	if only != nil {
		n := len(args)
		where += fmt.Sprintf(` AND r.aggregate_type=$%d AND r.namespace=$%d AND r.aggregate_id=$%d`, n+1, n+2, n+3)
		args = append(args, only.aggregate, only.namespace, only.id)
	}
	rows, err := c.db.Query(ctx, `SELECT r.aggregate_type, r.namespace, r.aggregate_id, r.name, r.attempt, r.outside, `+resourceLoopRow+`
		FROM loom_resources r WHERE `+where+` ORDER BY r.opened_at, r.outside`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var r looplessResource
		if err := rows.Scan(&r.in.aggregate, &r.in.namespace, &r.in.id, &r.name, &r.attempt, &r.outside, &r.row); err != nil {
			return nil, err
		}
		all = append(all, r)
	}
	return all, rows.Err()
}

// looplessCounts is how many of them each driver has.
func (c *Client) looplessCounts(ctx context.Context) (heldByDriver, error) {
	where, args := c.looplessResourcesAre()
	return c.countByDriver(ctx, c.db, `SELECT r.driver, count(*) FROM loom_resources r WHERE `+where+` GROUP BY r.driver`, args...)
}

// looplessReport is what was last logged of them, by outside name, and when.
type looplessReport struct {
	held map[string]bool
	at   time.Time
}

// checkLooplessResources is one turn of the watch. Like the report of drivers
// it logs new ones at once, all of them again every resourceReportEvery, and
// once when there are none any more.
func (c *Client) checkLooplessResources(ctx context.Context, said *looplessReport) error {
	all, err := c.looplessResources(ctx, nil)
	if err != nil {
		return err
	}
	now := c.clock.Now()
	if len(all) == 0 {
		if len(said.held) > 0 {
			c.log.InfoContext(ctx, "every held resource has a loop again, or is released or being released")
		}
		said.held = nil
		return nil
	}
	held, fresh := make(map[string]bool, len(all)), 0
	for _, r := range all {
		held[r.outside] = true
		if !said.held[r.outside] {
			fresh++
		}
	}
	if fresh > 0 || now.Sub(said.at) >= resourceReportEvery {
		// The new ones first: there may be more than are named.
		slices.SortStableFunc(all, func(a, b looplessResource) int {
			switch was := said.held[a.outside]; {
			case was == said.held[b.outside]:
				return 0
			case was:
				return 1
			}
			return -1
		})
		c.reportLooplessResources(ctx, all)
		said.at = now
	}
	said.held = held // one that comes back is new again
	return nil
}

func (c *Client) reportLooplessResources(ctx context.Context, all []looplessResource) {
	ended, elsewhere := 0, 0
	for _, r := range all {
		if r.row {
			elsewhere++
		} else {
			ended++
		}
	}
	var named []string
	for _, r := range all[:min(len(all), looplessNamed)] {
		why := "its loop has ended"
		if r.row {
			why = "this build has no loop of " + r.in.aggregate
		}
		named = append(named, fmt.Sprintf("%s/%s/%s %s/%d %s (%s)", r.in.aggregate, r.in.namespace, r.in.id, r.name, r.attempt, r.outside, why))
	}
	if more := len(all) - len(named); more > 0 {
		named = append(named, fmt.Sprintf("and %d more", more))
	}
	attrs := []any{"attempts", len(all), "loop_ended", ended, "loop_not_in_this_build", elsewhere, "held", strings.Join(named, ", "),
		"remedy", "release each as an operator (ReleaseResource, resources release), or bring its loop back: resources list shows next=" + ResourceActionOperatorRelease}
	if elsewhere > 0 {
		attrs = append(attrs, "caution", "another build may still have the loops this one lacks, and then they release them: make sure that none runs before you do")
	}
	c.log.ErrorContext(ctx, "resources are held and no loop will release them: they run until an operator does", attrs...)
}
