package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// The timer runner fires due timers side by side, at most
// Config.TimerConcurrency of them, so that one whose call hangs holds up
// nothing but its own slot. One goroutine decides (timerRunner, which only it
// touches) and each fire has one of its own.
//
// A row is claimed by the goroutine that fires it, once it has its slot. Until
// then it stays due in the store, for this process or another one: what waits
// for a slot spends no lease, and so cannot be fired again for having waited.
//
// Some rows have to wait for others all the same. Each is in a lane
// (timerLane): that of the aggregate instance its command goes to, that of the
// instance whose event a durable retry reacts to, or one of its own. A lane
// fires one row at a time, in due order, also across processes: a claim is
// marked in the row's meta (timerClaimed), and no process starts a row whose
// lane holds one that another process fires. On SQLite the file of a claim says
// so for as long as it fires, and gives the row back if its process dies
// (timer_hold.go).

const (
	// timerPage is how many due rows are read at a time.
	timerPage = 500
	// timerLaneRows bounds what is remembered of one lane. The rest of it is
	// read again when that is spent.
	timerLaneRows = 1000
	// timerConcurrencyMax is the most that Config.TimerConcurrency defaults to.
	timerConcurrencyMax = 8
)

// timerRow is a due row as it was read, unclaimed.
type timerRow struct {
	key, lane string
	at        time.Time
	writes    bool   // it fires a command: one transaction from end to end
	claim     string // the last claim on it, on SQLite (timerClaimedBy)
}

// timerFired is how a fire ended.
type timerFired struct {
	row  timerRow
	lost bool // not fired: the row had changed, or another process has it
	err  error
}

type timerRunner struct {
	c     *Client
	limit int
	done  chan timerFired // has room for every fire, so none waits for a reader

	firing map[string]timerRow // by key
	busy   map[string]bool     // the lanes of those

	// One pass over the due rows, in due order. It reads no further than it
	// takes to fill the slots, and starts anew at every poll.
	waiting []timerRow // read, and behind another row of their lane
	after   timerRow   // the last row read
	more    bool       // there may be rows after that
	remains map[string]int
	shut    map[string]bool // lanes that nothing is started from in this pass

	// failed are lanes left alone until the next poll: a fire of theirs could
	// not be recorded, or its row was lost.
	failed map[string]bool
}

func (c *Client) newTimerRunner(limit int) *timerRunner {
	r := &timerRunner{c: c, limit: limit, done: make(chan timerFired, limit), firing: map[string]timerRow{}, busy: map[string]bool{}}
	r.poll()
	return r
}

// poll forgets what the last poll found out.
func (r *timerRunner) poll() {
	r.failed = map[string]bool{}
	r.restart()
}

func (r *timerRunner) restart() {
	r.waiting, r.after, r.more = nil, timerRow{}, true
	r.remains, r.shut = map[string]int{}, map[string]bool{}
}

// fill starts due timers until every slot is taken or none is left that can
// start now.
func (r *timerRunner) fill(ctx context.Context) error {
	for len(r.firing) < r.limit && ctx.Err() == nil {
		if row, ok := r.next(); ok {
			r.start(ctx, row)
			continue
		}
		if !r.more {
			return nil
		}
		if err := r.read(ctx); err != nil {
			r.waiting, r.more = nil, false // until the next poll
			return err
		}
	}
	return nil
}

// next takes the first row that can start now. Rows of one lane keep their
// order: behind one that cannot start, none of them can.
func (r *timerRunner) next() (row timerRow, found bool) {
	writing := false
	for _, f := range r.firing {
		writing = writing || f.writes
	}
	behind := map[string]bool{}
	kept := r.waiting[:0]
	for i, row := range r.waiting {
		if r.failed[row.lane] {
			continue // the next poll reads it again
		}
		_, same := r.firing[row.key]
		// SQLite has one writer. A command would wait for the one before it
		// inside the store, on a claimed row, and fail if that took longer
		// than the store's own limit.
		if same || r.busy[row.lane] || behind[row.lane] || row.writes && writing && r.c.pool == nil {
			behind[row.lane] = true
			kept = append(kept, row)
			continue
		}
		r.waiting = append(kept, r.waiting[i+1:]...)
		return row, true
	}
	r.waiting = kept
	return timerRow{}, false
}

func (r *timerRunner) start(ctx context.Context, row timerRow) {
	r.firing[row.key], r.busy[row.lane] = row, true
	r.c.goClocked(ctx, "timers", func(ctx context.Context) {
		fired := timerFired{row: row}
		defer func() { r.done <- fired }()
		hold, err := r.c.holdTimer(ctx, row)
		if err != nil {
			fired.lost, fired.err = true, err
			return
		}
		settled := false
		defer func() { hold.end(settled) }()
		d, ok, err := r.c.claimTimer(ctx, row, hold)
		if err != nil || !ok {
			// After an error the row may be claimed all the same.
			settled, fired.lost, fired.err = err == nil, true, err
			return
		}
		if fired.err = r.c.fireClaimed(ctx, d); fired.err != nil {
			settled = r.c.releaseTimer(d)
			return
		}
		settled = true
	})
}

// finished gives a fire's slot and lane back. If nothing read is left, what
// has come due meanwhile is looked for without waiting for the poll.
func (r *timerRunner) finished(f timerFired) {
	delete(r.firing, f.row.key)
	delete(r.busy, f.row.lane)
	if f.lost || f.err != nil {
		r.failed[f.row.lane] = true
		return
	}
	if len(r.waiting) == 0 && !r.more {
		r.restart()
	}
}

// read takes the next page of due rows, then finds which lanes other processes
// are firing from. In this order a claim cannot slip between the two: a row
// claimed before the page is not in it, but is found by the second statement
// for as long as it fires, and one claimed after it is in the page, ahead of
// the rest of its lane, and is lost when this process tries to claim it.
//
// On SQLite a pass begins with the claims whose process has gone: their rows are
// due again before the first page is read, so they are in their old place.
func (r *timerRunner) read(ctx context.Context) error {
	if r.after == (timerRow{}) {
		held, _, err := r.c.sweepTimerHolds(ctx)
		if err != nil {
			return err
		}
		r.shutHeld(held)
	}
	page, err := r.c.timerRows(ctx, `fire_at <= now() AND (fire_at, key) > ($2, $3) ORDER BY fire_at, key LIMIT $4`,
		r.after.at, r.after.key, timerPage)
	if err != nil {
		return err
	}
	if r.more = len(page) == timerPage; len(page) == 0 {
		return nil
	}
	r.after = page[len(page)-1]
	marked := `meta->>'` + timerClaimed + `' = ` + timerClaimMark
	if r.c.pool == nil {
		marked = `meta->>'` + timerClaimed + `' = fire_at`
	}
	claimed, err := r.c.timerRows(ctx, `fire_at > now() AND fire_at <= now() + make_interval(secs => $2) AND `+marked, timerLease.Seconds())
	if err != nil {
		return err
	}
	for _, row := range claimed {
		if _, own := r.firing[row.key]; !own {
			r.shut[row.lane] = true
		}
	}
	// A row restored by now may be missing from the page.
	held, restored, err := r.c.sweepTimerHolds(ctx)
	if err != nil {
		return err
	}
	r.shutHeld(held)
	r.shutHeld(restored)
	fires := map[string]bool{}
	for _, claim := range held {
		fires[claim.ID] = true
	}
	for _, row := range page {
		if row.claim != "" && !fires[row.claim] {
			_, fires[row.claim] = heldHere(row.claim) // a database without a file
		}
		if _, own := r.firing[row.key]; own || fires[row.claim] || r.remains[row.lane] == timerLaneRows {
			// It is due again while it fires, here or in another client whose
			// lease ran out, or there are too many: what is behind it in the
			// lane waits for the next pass too.
			r.shut[row.lane] = true
		}
		if r.shut[row.lane] || r.failed[row.lane] {
			continue
		}
		r.remains[row.lane]++
		r.waiting = append(r.waiting, row)
	}
	return nil
}

// shutHeld shuts the lanes of claims that this runner does not fire itself.
func (r *timerRunner) shutHeld(claims []timerClaim) {
	for _, claim := range claims {
		if _, own := r.firing[claim.Key]; !own && claim.Service == r.c.reg.Service {
			r.shut[claim.Lane] = true
		}
	}
}

// timerRows reads rows of the timer table for the runner, without what they
// would fire.
func (c *Client) timerRows(ctx context.Context, where string, args ...any) ([]timerRow, error) {
	rows, err := c.db.Query(ctx, `
		SELECT key, command_type, fire_at, namespace, COALESCE(command->>'aggregate_id', ''),
		       COALESCE(command->>'process', ''), COALESCE(command->'event'->>'aggregate_type', ''),
		       COALESCE(command->'event'->>'aggregate_id', ''), COALESCE(meta->>'`+timerClaimedBy+`', '')
		FROM loom_timers WHERE service = $1 AND `+where, append([]any{c.reg.Service}, args...)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []timerRow
	for rows.Next() {
		var row timerRow
		var cmdType, namespace, id, process, eventOf, eventID string
		if err := rows.Scan(&row.key, &cmdType, &row.at, &namespace, &id, &process, &eventOf, &eventID, &row.claim); err != nil {
			return nil, err
		}
		switch cmdType {
		case tickType:
			row.lane = timerLane("tick", row.key)
		case retryTimerType:
			row.lane = timerLane("retry", process, eventOf, namespace, eventID)
		default:
			row.lane, row.writes = timerLane("command", c.commandOwner(cmdType), namespace, id), true
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

func timerLane(parts ...string) string {
	raw, _ := json.Marshal(parts)
	return string(raw)
}

// commandOwner names the aggregate or the record that a command is for. One
// that this build does not know is taken for its own.
func (c *Client) commandOwner(cmdType string) string {
	if agg, _ := c.reg.aggregateForCommand(cmdType); agg != nil {
		return "aggregate " + agg.Name
	}
	if rec, _ := c.reg.recordForCommand(cmdType); rec != nil {
		return "record " + rec.Name
	}
	return cmdType
}

// timerClaimed is the key in a row's meta that marks it as claimed, and not
// just due soon. Its value is the lease, as microseconds: the mark counts only
// while fire_at is still that, so whatever writes fire_at afterwards needs not
// know of it. A release without it neither sets nor heeds it.
const timerClaimed = "claimed_until"

const timerClaimMark = `((extract(epoch FROM fire_at) * 1000000)::bigint)::text`

// claimTimer leases one due row in one autocommitted statement, if it is still
// as it was read. SKIP LOCKED passes over one that somebody is writing, and the
// pushed-out fire_at keeps other pollers off it afterwards, with no lock held.
// hold is what holdTimer answered for the row.
func (c *Client) claimTimer(ctx context.Context, row timerRow, hold *timerHold) (d dueTimer, ok bool, err error) {
	d = dueTimer{key: row.key, dueAt: row.at}
	if c.pool == nil {
		// one writer, so nothing to skip: the condition on fire_at is enough.
		// SQLite gives a time in RETURNING no type, so the lease is bound.
		d.leasedAt = c.workflowNow().Add(timerLease)
		err = c.db.QueryRow(ctx, `
			UPDATE loom_timers SET fire_at = $4, meta = json_set(meta, '$.`+timerClaimed+`', $5, '$.`+timerClaimedBy+`', $6)
			WHERE service = $1 AND key = $2 AND fire_at = $3
			RETURNING command_type, command_version, command, meta, created_at`,
			c.reg.Service, row.key, row.at, d.leasedAt, d.leasedAt.UnixMicro(), hold.id).
			Scan(&d.cmdType, &d.cmdVersion, &d.cmd, &d.meta, &d.storedAt)
	} else {
		err = c.db.QueryRow(ctx, `
			UPDATE loom_timers t SET fire_at = lease.fire_at, meta = t.meta || jsonb_build_object('`+timerClaimed+`', `+
			strings.ReplaceAll(timerClaimMark, "fire_at", "lease.fire_at")+`)
			FROM (
				SELECT service, key FROM loom_timers
				WHERE service = $1 AND key = $2 AND fire_at = $3
				FOR UPDATE SKIP LOCKED
			) due, (SELECT now() + make_interval(secs => $4) AS fire_at) lease
			WHERE t.service = due.service AND t.key = due.key
			RETURNING t.command_type, t.command_version, t.command, t.meta, t.fire_at, t.created_at`,
			c.reg.Service, row.key, row.at, timerLease.Seconds()).
			Scan(&d.cmdType, &d.cmdVersion, &d.cmd, &d.meta, &d.leasedAt, &d.storedAt)
	}
	if errors.Is(err, ErrNoRows) {
		return d, false, nil
	}
	return d, err == nil, err
}

// startTimerRunner fires due timers until ctx ends. Runs on every
// instance of the newest generation alive (every instance, with no
// generations); leases make concurrent runners safe.
func (c *Client) startTimerRunner(ctx context.Context, poll time.Duration, limit int) {
	c.goClocked(ctx, "timers", func(ctx context.Context) {
		c.clock.Idle(ctx)
		select {
		case <-ctx.Done():
			return
		case <-c.beatReady():
		}
		t := c.clock.NewTicker(ctx, poll)
		defer t.Stop()
		r := c.newTimerRunner(limit)
		var ensured time.Time
		for {
			// the newest build's registry is the schedule: read it into
			// the timer table now and again (schedules.go)
			if c.newest() && c.clock.Since(ensured) >= scheduleEnsure {
				if err := c.ensureSchedules(ctx); err != nil {
					if ctx.Err() != nil {
						return
					}
					c.log.ErrorContext(ctx, "schedules not written", "error", err)
				} else {
					ensured = c.clock.Now()
				}
			}
			r.poll()
			for polled := false; !polled; {
				// an instance a newer generation has superseded leaves the
				// timers to it: they hold commands, and the newest build is
				// the one to run them (instances.go)
				if c.newest() {
					if err := r.fill(ctx); err != nil && ctx.Err() == nil {
						c.log.ErrorContext(ctx, "timer runner failed", "error", err)
					}
				}
				select {
				case <-ctx.Done():
					return
				case <-t.C():
					polled = true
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

// keptConnections is what this client keeps of its pool for as long as it runs
// or leads. A client that may find resources later counts the lease for them.
func (c *Client) keptConnections(stands bool) (n int, what string) {
	var each []string
	if c.pool != nil {
		each = append(each, "one to LISTEN")
	}
	if stands {
		each = append(each, "one for the process lease")
	}
	if c.pool != nil && c.runsResources() && !c.localResources() {
		each = append(each, "one for the resource lease")
	}
	return len(each), strings.Join(each, ", ")
}

// timerSlots is how many timers may fire at once: Config.TimerConcurrency, or
// half the pool up to timerConcurrencyMax, if that fits.
//
// A timer uses one connection at a time, but may keep it for as long as it
// runs: a command's handler runs in its transaction, and an Every function may
// open one of its own. That function, like a handler that reads through the
// pool, then waits for a second one. So a pool has to have the connections
// that are kept for good, one for each timer, and one more. With that every
// lease gets its connection whatever the timers do, and of the timers that
// wait for a second connection one always gets it. With one less, as many
// functions as there are slots can wait for each other for ever.
func (c *Client) timerSlots(ctx context.Context, stands bool) (int, error) {
	kept, what := c.keptConnections(stands)
	var have int
	if c.pool != nil {
		have = int(c.pool.Config().MaxConns)
	} else {
		have = c.sqlite.Stats().MaxOpenConnections
	}
	slots := c.timerConcurrency
	if slots == 0 {
		slots = max(1, min(timerConcurrencyMax, have/2, have-kept-1))
	}
	if least := kept + slots + 1; have < least {
		return 0, fmt.Errorf("loom: this client may keep %d connections of its pool (%s), may fire %d at a time of its timers, each of which may hold one, and needs one more to work with: MaxConns is %d, set it to at least %d%s",
			kept, what, slots, have, least, fewerTimers(slots, kept))
	}
	if slots == 1 && c.timerConcurrency == 0 {
		c.log.WarnContext(ctx, "the pool leaves room for one timer at a time, so a slow one delays the rest: set MaxConns higher", "max_conns", have, "for_two", kept+3)
	}
	return slots, nil
}

func fewerTimers(slots, kept int) string {
	if slots == 1 {
		return ""
	}
	return fmt.Sprintf(", or Config.TimerConcurrency lower (with 1, a pool of %d is enough)", kept+2)
}
