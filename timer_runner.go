package loom

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"
)

// The timer runner fires one due timer at a time, or as many side by side as
// Config.TimerConcurrency asks for, so that one whose call hangs holds up
// nothing but its own slot. One goroutine decides (timerRunner, which only it
// touches), each fire has one of its own, and so has the read of a page of due
// rows (timer_backlog.go): a fire that ends is handled at once, however many
// rows are due, and before another page is read.
//
// A row is claimed by the goroutine that fires it, once it has its slot and its
// share of the pool (pool_shares.go). Until then it stays due in the store, for
// this process or another one: what waits for them spends no lease, and so
// cannot be fired again for having waited.
//
// Some rows have to wait for others all the same. Each is in a lane
// (timerLane): that of the aggregate instance its command goes to, that of the
// instance whose event a durable retry reacts to, or one of its own. A lane
// fires one row at a time, in due order, also across processes: a claim is
// marked in the row's meta (timerClaimed), and only the first row of a lane that has
// no claimed one can be claimed (timer_lane.go). On SQLite the file of a claim says
// so for as long as it fires, and gives the row back if its process dies
// (timer_hold.go).
//
// Lanes take turns, so one with a large backlog delays no other.

// timerRow is a due row as it was read, unclaimed.
type timerRow struct {
	key, lane string
	at        time.Time
	writes    bool   // it fires a command: one transaction from end to end
	marked    bool   // it is claimed, or was when its lease ran out (timerClaimed)
	claim     string // the last claim on it, on SQLite (timerClaimedBy)

	over []timerRow // the locked rows of its lane that are passed over (timer_locked.go)
}

// goesOn says whether the row is a command that is deleted once it has run
// (fireOn). A schedule's tick may be a command too, but its row stays.
func (row timerRow) goesOn() bool {
	return row.writes && !strings.HasPrefix(row.key, scheduleKeyPrefix)
}

// timerFired is how a fire ended.
type timerFired struct {
	row  timerRow
	lost bool // not fired: the row had changed, or another process has it
	err  error

	// next is set by a fire whose command has run, before its row is deleted. It
	// has to be answered: with the row to go on with, or with none, and then the
	// fire ends as any other.
	next chan *timerRow
	// before is a row of the lane that goes before row, which was not fired: one that has
	// to fire first, or that somebody fires. When going on with row failed it is the one
	// that was fired. That is due again if it could not be deleted either.
	before *timerRow
	// locked are the first rows of the lane, if another transaction holds them locked, and free is the first that
	// is not (lostTimer).
	locked []timerRow
	free   *timerRow
}

type timerRunner struct {
	c     *Client
	limit int
	done  chan timerFired // has room for all that every fire says, so none waits for a reader

	firing map[string]timerRow // by key
	handed map[string]timerRow // by key of the row it was handed over for: may not be deleted yet

	// backlogs share the slots. SQLite has one writer: a command would
	// wait for the one before it inside the store, on a claimed row, and fail if
	// that took longer than the store's own limit. So there commands are a
	// backlog of their own, which has one slot and cannot hide the rest.
	backlogs []*timerBacklog
	last     *timerBacklog // the one that the last start was from

	reading *timerRead      // the read under way
	pages   chan *timerRead // has room for it
	widened int64           // Client.widened when the lanes were read
	stopped bool            // nothing is read or started until the next poll: a read failed

	unwritten bool      // the schedules are due to be written (schedules.go), which takes a slot
	written   time.Time // when they were
}

func (c *Client) newTimerRunner(limit int) *timerRunner {
	r := &timerRunner{c: c, limit: limit, done: make(chan timerFired, 2*limit), firing: map[string]timerRow{}, handed: map[string]timerRow{}, pages: make(chan *timerRead, 1), widened: c.widened.Load()}
	sizes := c.timerSizes
	if sizes == (timerSizes{}) {
		sizes = timerSizes{timerPage, timerLaneRows, timerLanesFew}
	}
	sizes.few = max(sizes.few, 2*limit)
	if c.pool != nil {
		r.backlogs = []*timerBacklog{newTimerBacklog(func(bool) bool { return true }, limit, sizes)}
	} else {
		r.backlogs = []*timerBacklog{
			newTimerBacklog(func(writes bool) bool { return writes }, 1, sizes),
			newTimerBacklog(func(writes bool) bool { return !writes }, limit, sizes),
		}
	}
	r.poll()
	return r
}

// poll has what was put off looked at again.
func (r *timerRunner) poll() {
	r.stopped = false
	for _, b := range r.backlogs {
		b.poll()
	}
}

// fill starts due timers until every slot is taken or none is known that can
// start now, and has more of them read if few are known. It waits for nothing but the
// schedules, which come first if they are due to be written.
func (r *timerRunner) fill(ctx context.Context) {
	r.writeSchedules(ctx)
	for len(r.firing) < r.limit && ctx.Err() == nil {
		row, ok := r.next()
		if !ok {
			break
		}
		r.start(ctx, row)
	}
	if len(r.done) == 0 && ctx.Err() == nil { // what has ended comes first
		r.read(ctx)
	}
}

// writeSchedules writes the schedules if that is due and a slot is free. It takes the slot, and a
// timer's share: it needs a connection and may wait for a row that a timer has locked, and that timer for a
// connection. So it counts as a timer (planPool), and where one fires at a time they take turns, as in
// v0.223.0. While it waits for a slot none is taken again: fill comes here first, and
// handOver ends the fire that asks. So it has its turn also if timers are always due.
func (r *timerRunner) writeSchedules(ctx context.Context) {
	if !r.unwritten || len(r.firing) >= r.limit || ctx.Err() != nil {
		return
	}
	r.unwritten = false // after an error it is tried again at the next poll
	// With a slot free, only the reading of open deliveries can have the last share (runOpenDeliveries).
	end, err := r.c.shares.forTimer(ctx, func() func() { return r.c.clock.Waits(ctx) })
	if err != nil {
		return // the runner is stopping
	}
	defer end()
	if !r.c.newest() { // superseded while it waited: it is the newer build's schedule
		return
	}
	if err := r.c.ensureSchedules(ctx); err == nil {
		r.written = r.c.clock.Now()
	} else if ctx.Err() == nil {
		r.c.log.ErrorContext(ctx, "schedules not written", "error", err)
	}
}

// fillAll is fill for who drives a runner by hand: it waits for what is read.
func (r *timerRunner) fillAll(ctx context.Context) error {
	for {
		r.fill(ctx)
		if r.reading == nil {
			return nil
		}
		if err := r.took(<-r.pages); err != nil {
			return err
		}
	}
}

// next takes the row whose turn it is among those that can start now.
func (r *timerRunner) next() (row timerRow, found bool) {
	if r.stopped {
		return timerRow{}, false
	}
	r.relane()
	var from *timerBacklog
	at := 0
	for _, b := range r.backlogs {
		i := b.next()
		if i < 0 {
			continue
		}
		// They take turns, and the row that is due first begins.
		if from == nil || r.last == from || r.last == nil && b.turns[i].rows[0].at.Before(from.turns[at].rows[0].at) {
			from, at = b, i
		}
	}
	if from == nil {
		return timerRow{}, false
	}
	r.last = from
	return from.take(at), true
}

// begins notes that row fires.
func (r *timerRunner) begins(row timerRow) {
	r.firing[row.key] = row
	if r.reading != nil {
		r.reading.ours[row.key] = row.at
	}
}

func (r *timerRunner) start(ctx context.Context, row timerRow) {
	r.begins(row)
	r.c.goClocked(ctx, "timers", func(ctx context.Context) {
		fired := timerFired{row: row}
		defer func() { r.done <- fired }()
		defer r.c.caught(ctx, "timer "+row.key, &fired.err)
		end, err := r.c.shares.forTimer(ctx, func() func() { return r.c.clock.Waits(ctx) })
		if err != nil {
			fired.lost = true // the runner is stopping
			return
		}
		defer end()
		if ctx.Err() != nil || !r.c.newest() { // superseded while it waited: it is the newer build's
			fired.lost = true
			return
		}
		hold, err := r.c.holdTimer(ctx, row)
		if err != nil {
			fired.lost, fired.err = true, err
			return
		}
		settled := false
		defer func() { hold.end(settled) }()
		past, cancel := pastStop(ctx, r.c.stopGrace)
		defer cancel()
		d, ok, err := r.c.claimTimer(past, row, hold, nil)
		if err != nil || !ok {
			// After an error the row may be claimed all the same.
			settled, fired.lost, fired.err = err == nil, true, err
			if err == nil {
				r.c.lostTimer(ctx, row, &fired)
			}
			return
		}
		if r.c.pool != nil && row.goesOn() {
			r.fireOn(ctx, &fired, d)
			return
		}
		if fired.err = r.c.fireClaimed(ctx, d); fired.err != nil {
			settled = r.c.releaseTimer(d)
			return
		}
		settled = true
	})
}

// fireOn fires the claimed command of fired.row on PostgreSQL, and then others
// for as long as it is handed another (handOver). One round trip
// deletes the row that was fired and claims the next (claimTimer), so a lane alone with its
// backlog, or a client with one slot, needs no more of them than if the rows were claimed together, and
// still none is claimed before it can start.
//
// That statement records a command that has run, so a stop does not cut it off. If one comes
// meanwhile, the next command does not start and its claim is given back.
//
// If somebody waits for a share this fire goes on with none, and gives its own away. But not
// before its row is deleted: a command under way may have that locked, and may wait for a
// connection itself.
func (r *timerRunner) fireOn(ctx context.Context, fired *timerFired, d dueTimer) {
	c := r.c
	for {
		err := c.fireTimer(ctx, d.key, d.cmdType, d.cmdVersion, d.cmd, d.meta, sealedWhen{at: d.storedAt})
		var next *timerRow
		if err == nil && ctx.Err() == nil && c.newest() && !c.shares.wanted() {
			answer := make(chan *timerRow, 1)
			r.done <- timerFired{row: fired.row, next: answer}
			select {
			case next = <-answer:
			case <-ctx.Done():
			}
		}
		if next == nil {
			if fired.err = c.settleFired(ctx, d, err); fired.err != nil {
				c.releaseTimer(d)
			}
			return
		}
		var claimed dueTimer
		var ok bool
		superseded := !c.newest() // since the answer was given: the next one is the newer build's
		if !superseded {
			claimed, ok, err = c.claimTimer(recording(ctx), *next, nil, &d)
		}
		before := fired.row
		fired.row = *next
		if err != nil || superseded {
			// d has fired, so it is given back only if it cannot be removed either.
			if gone := c.deleteClaimed(recording(ctx), c.db, d); gone != nil {
				c.releaseTimer(d)
				err = errors.Join(err, gone)
			}
			fired.lost, fired.err = true, err
			if before.lane == next.lane {
				fired.before = &before
			}
			return
		}
		if !ok {
			fired.lost = true
			c.lostTimer(ctx, *next, fired)
			return
		}
		if d = claimed; !c.newest() { // the claim may have waited for whoever had the row that fired
			fired.lost = true
			c.releaseTimer(d)
			return
		}
	}
}

// handOver answers a fire whose command has run. It goes on with the next row of
// its lane if that is the only one that could start in its place. With one slot it goes on with whichever lane has
// its turn: nobody else could start a row behind the fired one before that is deleted. If the
// schedules wait for a slot, or a newer build has come up since the fire asked, it does not go on.
func (r *timerRunner) handOver(f timerFired) *timerRow {
	b := r.backlogOf(f.row.lane) // there is one, on PostgreSQL
	r.relane()
	i := b.first()
	if r.stopped || r.unwritten || !r.c.newest() || i >= 0 && r.limit > 1 {
		return nil
	}
	if i < 0 {
		i = slices.IndexFunc(b.turns, func(q *timerQueue) bool { return q.lane == f.row.lane })
	}
	if i < 0 || !b.turns[i].rows[0].goesOn() {
		return nil
	}
	r.finished(timerFired{row: f.row})
	row := b.take(i)
	r.begins(row)
	r.handed[row.key] = f.row
	if r.reading != nil {
		r.reading.ours[f.row.key] = f.row.at
	}
	return &row
}

// finished gives a fire's slot and lane back.
func (r *timerRunner) finished(f timerFired) {
	if f.next != nil {
		f.next <- r.handOver(f)
		return
	}
	delete(r.firing, f.row.key)
	delete(r.handed, f.row.key)
	lost := f.lost || f.err != nil
	if lost && r.reading != nil {
		r.reading.unsure[f.row.lane] = true
	}
	for _, b := range r.backlogs {
		b.credit++
		if b.has(f.row.writes) {
			b.finished(f.row, lost)
			if r.locked(b, f) {
				continue
			}
			if f.before != nil {
				b.goesFirst(f.row, *f.before)
			}
		}
	}
}

// startTimerRunner fires due timers until ctx ends. Runs on every
// instance of the newest generation alive (every instance, with no
// generations); leases make concurrent runners safe.
func (c *Client) startTimerRunner(ctx context.Context, poll time.Duration, limit int) {
	c.goClocked(ctx, "timers", func(ctx context.Context) {
		goesOn := c.clock.Waits(ctx)
		select {
		case <-ctx.Done():
			return
		case <-c.beatReady():
			goesOn()
		}
		t := c.clock.NewTicker(ctx, poll)
		defer t.Stop()
		for err := c.widenLanes(ctx); err != nil; err = c.widenLanes(ctx) {
			if ctx.Err() == nil {
				c.log.ErrorContext(ctx, "timer runner failed", "error", err)
			}
			select {
			case <-ctx.Done():
				return
			case <-t.C():
			}
		}
		r := c.newTimerRunner(limit)
		for {
			// the newest build's registry is the schedule: read it into
			// the timer table now and again (schedules.go)
			r.unwritten = c.clock.Since(r.written) >= scheduleEnsure
			r.poll()
			began := c.clock.Now()
			for polled := false; !polled; {
				// an instance a newer generation has superseded leaves the
				// timers and the schedules to it: they hold commands, and the newest build is
				// the one to run them (instances.go)
				if c.newest() {
					r.fill(ctx)
				}
				// A read under way is this goroutine's work, so a simulated
				// clock does not move on until it is taken in.
				var tick <-chan time.Time
				if r.reading == nil {
					tick = t.C()
				}
				select {
				case <-ctx.Done():
					return
				case <-tick:
					polled = true
				case p := <-r.pages:
					if err := r.took(p); err != nil && ctx.Err() == nil {
						c.log.ErrorContext(ctx, "timer runner failed", "error", err)
					}
					polled = c.clock.Since(began) >= poll // one read may follow another for longer
				case f := <-r.done:
					if f.err != nil && ctx.Err() == nil {
						c.log.ErrorContext(ctx, "timer runner failed", "key", f.row.key, "error", f.err)
					}
					r.finished(f)
				}
			}
		}
	})
}
