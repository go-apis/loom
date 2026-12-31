//go:build !v0223

package main

import (
	"context"
	"database/sql"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/go-apis/loom"
)

const build = "candidate"

func shaped(a *loom.AggregateDef) *loom.AggregateDef {
	a.StateShape = "compat 1"
	return a
}

func stop(_ func(), c *loom.Client) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	must(c.Close(ctx))
}

func snapshots(d *sql.DB) {
	fmt.Printf("ok   of %d snapshots of the shared streams the candidate wrote %d last, v0.223.0 the others\n",
		count(d, `SELECT count(*) FROM loom_snapshots`),
		count(d, `SELECT count(*) FROM loom_snapshots WHERE shape_version = version`))
}

// upgrade takes over a store that seed left, already migrated.
func upgrade(ctx context.Context, d *sql.DB, pool *pgxpool.Pool) {
	c := client(pool)
	unshaped := count(d, `SELECT count(*) FROM loom_snapshots WHERE shape IS NULL`)
	check(unshaped >= streams && count(d, `SELECT count(*) FROM loom_snapshots WHERE shape IS NOT NULL`) == 0,
		"%d snapshots of v0.223.0, none with a shape", unshaped)
	// One that lacks a field's value, as an old shape would.
	_, err := d.Exec(`UPDATE loom_snapshots SET state='{"count":5}' WHERE aggregate_id=$1`, id("stream", 0).String())
	must(err)
	for s := range streams {
		if v := loads(ctx, c, id("stream", s)); v != 7 {
			check(false, "stream %d is at %d", s, v)
		}
	}
	check(true, "all %d streams fold to the right state, also the one whose snapshot was spoiled", streams)

	page, err := c.Retries(ctx, loom.RetryFilter{Process: "react"})
	must(err)
	good := len(page.Items) == waiting
	for _, r := range page.Items {
		// The event has a @pii field, so an old reason is withheld.
		good = good && r.Attempts > 0 && r.Reason != "waiting for the gate" && r.Aggregate == "Doc" && r.NextAt != nil
	}
	check(good, "%d waiting reactions listed with their attempts, and the old reason withheld: %q", len(page.Items), page.Items[0].Reason)
	letters, err := c.DeadLetters(ctx, 100)
	must(err)
	var poisoned, refused []loom.DeadLetter
	for _, l := range letters {
		if l.Runner == "process:react" {
			poisoned = append(poisoned, l)
		} else {
			refused = append(refused, l)
		}
	}
	check(len(poisoned) == waiting && len(refused) == 2, "dead letters listed: %d reactions, %d timers", len(poisoned), len(refused))

	// v0.223.0 claimed a batch, so other rows that were due may be claimed too.
	claimed, far := map[string]string{}, ""
	timers := func() map[string]string {
		rows, err := d.Query(`SELECT key, fire_at FROM loom_timers`)
		must(err)
		defer rows.Close()
		all := map[string]string{}
		for rows.Next() {
			var key string
			var at any
			must(rows.Scan(&key, &at))
			when, ok := at.(time.Time)
			if !ok {
				when = time.UnixMicro(at.(int64))
			}
			all[key] = when.String()
			switch wait := time.Until(when); {
			case wait > time.Hour:
				far = key
			case wait > time.Minute:
				claimed[key] = when.String()
			}
		}
		must(rows.Err())
		return all
	}
	old := timers()
	leased := maps.Clone(claimed)
	check(far != "" && slices.ContainsFunc(slices.Collect(maps.Keys(leased)), func(key string) bool { return strings.Contains(key, id("killed", 0).String()) }),
		"%d rows were claimed by the killed v0.223.0", len(leased))
	must(c.Start(ctx, 50*time.Millisecond))
	check(within(20*time.Second, func() bool { n, _, _ := noted("fired"); return n >= near }), "the %d timers that came due fired", near)
	time.Sleep(2 * time.Second)
	n, keys, by := noted("fired")
	check(n == near && keys == near, "once each %v", by)
	now := timers()
	check(now[far] == old[far], "the timer of tomorrow still waits for its time")
	for key, at := range leased {
		check(now[key] == at, "claimed, and keeps the end of its lease: %s at %s", key, at)
		_, err = d.Exec(`UPDATE loom_timers SET fire_at=(SELECT min(at) FROM loom_events) WHERE key=$1`, key)
		must(err)
	}
	check(within(10*time.Second, func() bool { n, _, _ := noted("fired"); return n == near+1 }), "it fires when that has passed (moved to the past here)")

	must(os.WriteFile(*dir+"/ready", nil, 0600))
	check(within(10*time.Second, func() bool {
		page, err := c.Retries(ctx, loom.RetryFilter{})
		must(err)
		return len(page.Items) == 0
	}), "the waiting reactions succeeded and left the list")
	must(os.WriteFile(*dir+"/healed", nil, 0600))
	must(c.RedriveDeadLetter(ctx, poisoned[0].ID))
	by1 := loom.WithMeta(ctx, loom.Metadata{Actor: "operator"})
	for _, l := range []loom.DeadLetter{poisoned[1], refused[0]} {
		_, err := c.DismissDeadLetter(by1, l.ID, "tested")
		must(err)
	}
	left, err := c.DeadLetters(ctx, 100)
	must(err)
	records, err := c.DismissedDeadLetters(ctx, loom.DismissedFilter{})
	must(err)
	check(len(left) == len(letters)-3 && len(records.Items) == 2, "one old letter redriven, two dismissed, %d left", len(left))
	err = c.RedriveDeadLetter(ctx, poisoned[1].ID)
	check(err != nil, "a dismissed one cannot be redriven: %v", err)

	for range 3 { // to version 10, where a snapshot is due
		must(c.Dispatch(ctx, command(id("stream", 1), "", "")))
	}
	check(count(d, `SELECT count(*) FROM loom_snapshots WHERE aggregate_id=$1 AND version=10 AND shape_version=10 AND shape='compat 1'`,
		id("stream", 1).String()) == 1, "the next due write replaced an old snapshot by one with a shape")
	ticks := func() int { return loads(ctx, c, loom.ScheduleTarget("compat", "tick", ns, "").AggregateID) }
	before := ticks()
	check(within(10*time.Second, func() bool { return ticks() > before+1 }), "the schedule goes on")
	c2 := client(pool) // the one that ran the schedule would add streams meanwhile
	stop(nil, c)
	total := func(o loom.SnapshotBackfillOptions) loom.SnapshotCounts {
		r, err := c2.BackfillSnapshots(ctx, o)
		must(err)
		if !r.Done || len(r.Aggregates) != 1 || len(r.Failures) != 0 {
			check(false, "backfill: %+v", r)
		}
		return r.Aggregates[0]
	}
	plan := total(loom.SnapshotBackfillOptions{})
	done := total(loom.SnapshotBackfillOptions{Apply: true})
	again := total(loom.SnapshotBackfillOptions{Apply: true})
	check(plan.OtherShape >= streams-1 && plan.Saved == 0 && done.Saved == plan.Planned && again.Planned == 0,
		"backfill planned %d (%d of another shape), saved %d, and found nothing the second time", plan.Planned, plan.OtherShape, done.Saved)
	for s := range streams {
		loads(ctx, c2, id("stream", s))
	}
	check(count(d, `SELECT count(*) FROM loom_snapshots WHERE shape IS NULL OR shape_version <> version`) == 0, "every snapshot has a shape, and the streams load from them")
	stop(nil, c2)
}
