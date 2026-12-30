package loom

import (
	"context"
	"slices"
	"strconv"
	"time"
)

// What the timer runner knows of the due rows. However many there are, it reads
// a page of them at a time, remembers a bounded number, and finds the next row
// to start among those. There are four reads, each of one page:
//
//   - the sweep goes through all due rows in due order, to find lanes. It goes on
//     while few lanes are known, and by a page for every timerSweepEvery starts, so
//     that every lane is found, whatever is due before it. At the end it stays
//     there, and goes on with what comes due;
//   - a refill reads on for one lane, from its first row that was not
//     remembered, once those that were have been started;
//   - a look back, at each poll, reads the first rows that the sweep has passed. They
//     are due again, or were written late;
//   - a check, at a poll, asks whether rows that others had are due again.
//
// Those that have something to read take turns (timerReadKinds), and so do the
// backlogs. A poll gives a look back and checks something to do, and where a page takes
// longer to read than the poll there is one after each read: with turns the sweep and the
// refills go on all the same.
//
// So there is a bound on how long a due row waits, whatever the poll, however slow a read is and
// however many slots there are. A row can start while a slot of its backlog is free and nothing of
// its lane fires, here or elsewhere. Only the reads that are made while some due row can start and has
// not are counted here: a start waits for those. While no row can, polls may have pages read again
// and again for as long as the commands run, such as with two slots and one lane. Then a
// row waits for the end of a command, and not for a read.
//
//   - A row that is known and can start does so before anything is read (fill). So as a
//     counted read is made each lane with known rows is one that fires. Those are fewer than the
//     slots, and timerLanesFew or more allow for twice as many: the sweep is not paused, and there
//     is room for what it and the refills read.
//   - The row that can start is one that the sweep has yet to read, or its lane is waiting for a
//     refill. That kind of read then has something to do. Kinds that have had their turn since go
//     behind it, so of timerReadKinds counted reads of its backlog one is of that kind. There are
//     one or two backlogs, which take turns.
//   - Each page of a sweep, and of the refills of a lane, goes on from the one before, and
//     none is lost if it was read while no row could start. With n rows due the sweep has read all of
//     them after n/timerPage+1 pages, and so have the refills of one lane.
//   - A claim is lost if somebody else has claimed, armed again or cancelled the row since it was read, or has
//     given back one before it. The lane then forgets what it knows and waits for the next poll,
//     and until that there is one read of each kind at most that is not counted above. Then it needs a check,
//     and if that row is no longer due a refill, from its place on. So each lost claim adds timerReadKinds times
//     n/timerPage+3 counted reads at most, however short the time in which its lane is free.
//
// A row that comes due or is armed again meanwhile counts as one more in n, each time.
//
// Until every due row has been claimed, here or elsewhere, there are therefore at most
//
//	backlogs * timerReadKinds * ((1 + lanes that need refills) * (n/timerPage + 2) + claims lost * (n/timerPage + 3))
//
// counted reads, and each row starts once those, the rows before it in its lane, and the commands
// that have the slots, are done. A row that is written late, due before the place of the sweep, may have to wait for
// the next sweep first, as said below. The claims lost are finite too: each needs something else that was done to a due
// row, and an instance that claims one fires it, unless it is stopped or fails. So even a runner that loses
// every claim sees all of them fire (TestTimersPastTheFirstPageFire).
//
// Only while another transaction holds a row locked on PostgreSQL is a claim lost at each poll and nothing fires for it. Such a
// row cannot start before that transaction ends. What is behind it in its lane waits for timerLockedWait, and then fires (timer_locked.go).
//
// So the first sweep reads each due row once. A sweep from the start again has
// to be saved up for: timerSweepEvery fires pay for a page, and each poll gives
// timerPollPages. What is read for each timer that fires and for each poll
// therefore does not grow with the backlog. The price is that a row written late, due
// behind more than a page of rows that cannot start and before the place of the sweep, waits for the next one.
//
// That one costs as many pages as were due when the one before first came to its end, which is counted then, and no more than that one had read. It
// is not known what is due now. So for this wait n is the largest number of rows that were due at one time since the sweep before began, also
// if they have been cancelled meanwhile. However often a row was armed again and read, it counts once. Before such a row has been read
//
//   - the sweep under way comes to its end. It has n/timerPage+1 pages to read at most;
//   - the next one is saved up for. Each poll pays for more than one of its n/timerPage+1 pages. The poll that has them all begins it,
//     or if the sweep still has to read what has come due since, the first poll after that;
//   - the next one reads as many pages again.
//
// A page waits for its turn: that comes once in a round, which is timerReadKinds reads for each backlog. If each read takes longer than the
// poll there is a poll after each, so a round is also more than enough for whatever waits for a poll. So n/timerPage+2 rounds are enough for each of the three, and
//
//	3 * (n/timerPage + 2) * backlogs * timerReadKinds
//
// reads, with a poll after each, for all. That is more than it takes, and meant to be: it is simple, and grows with n alone. What comes due or is armed again
// ahead of the sweep meanwhile adds a round for each page of it. From then on the row waits as any other (TestALateTimerFiresAfterACancelledBacklog).
//
// If it turns out that some timers share a lane (Client.widen), all of this begins again. That happens once for each aggregate or
// record at most, and once for the retries, for as long as the client lives.

const (
	// timerPage is how many due rows are read at a time.
	timerPage = 500
	// timerLaneRows bounds what is remembered of one lane.
	timerLaneRows = 500
	// With fewer than timerLanesFew lanes that have a row to start the sweep
	// goes on. What is remembered of all lanes together is no more than so many
	// can have, and a page.
	timerLanesFew = 64
	// See above.
	timerSweepEvery = 64
	timerPollPages  = 2
)

// timerSizes are the first three of those. Only a test has others (Client.timerSizes).
type timerSizes struct{ page, laneRows, few int }

// The kinds of reads.
const (
	timerCheck = iota
	timerBack
	timerRefill
	timerSweep
	timerReadKinds
)

// timerPos is a place in the due order. That of keys is the store's, so only
// the store compares places.
type timerPos struct {
	at  time.Time
	key string
}

func (row timerRow) pos() timerPos { return timerPos{row.at, row.key} }

// timerQueue is what is known of a lane.
type timerQueue struct {
	lane string
	rows []timerRow // the first ones, in due order, without the one that fires
	busy bool       // one fires

	// more says that there may be rows after those, from there on.
	more bool
	from timerPos
	// waits leaves the lane alone until the next poll: another process fires a
	// row of it, or a fire could not be recorded, or its row was lost.
	waits bool
	// head is the key of that row. It goes before all others if it is due again,
	// so nothing starts until that is known.
	head string

	locked []lockedTimer // the first rows, if they were found locked (timer_locked.go)
	over   []timerRow    // those of them that are passed over until the next poll

	sweep  int  // the last sweep that found it
	closed bool // which has no more to add: a refill does

	inTurns, inRefills, inChecks bool // it is in those lists of its backlog
	counted                      int  // how many of its rows the backlog has counted
}

// passed notes that a row of the lane was read and is not remembered. It is the
// first such row, or behind that.
func (q *timerQueue) passed(row timerRow) {
	if !q.more || row.at.Before(q.from.at) {
		q.more, q.from = true, row.pos()
	}
	q.closed = true
}

// halt leaves the lane alone until the next poll, and has its rows read again
// then.
func (q *timerQueue) halt() {
	if len(q.rows) > 0 {
		q.rows, q.more, q.from, q.closed = nil, true, q.rows[0].pos(), true
	}
	q.waits = true
}

// had is halt for a lane of which somebody else has a row, or had it.
func (q *timerQueue) had(key string) {
	q.halt()
	q.head, q.over = key, nil
}

// timerBacklog is what is known of the due rows that share slots.
type timerBacklog struct {
	timerSizes
	has   func(writes bool) bool // which rows are in it
	slots int

	running int
	lanes   map[string]*timerQueue
	turns   []*timerQueue // those with rows. The first that can start is next
	rows    int           // how many those have
	locked  int           // how many locked rows are counted
	refills []*timerQueue // those without that have more
	checks  []*timerQueue // those whose head may be due again

	sweep   int       // counts them
	at      timerPos  // where the next page of it begins
	last    *timerRow // the last row of the page before, if that page was the last
	over    bool      // it has read all that is due
	pages   int       // how many it had read when it first came to the end, or fewer if what was due then fills only those
	ended   bool      // it has come there
	since   int       // starts since the last one
	credit  int       // fires that a new sweep can be paid with
	back    bool      // a look back is due
	started bool      // a page of this sweep has been read
	order   []int     // the kinds of reads. The one that had a turn last comes last
}

func newTimerBacklog(has func(bool) bool, slots int, sizes timerSizes) *timerBacklog {
	b := &timerBacklog{timerSizes: sizes, has: has, slots: slots, order: []int{timerCheck, timerBack, timerRefill, timerSweep}}
	b.reset()
	return b
}

// reset forgets all but which lanes are busy, and since when rows are locked.
func (b *timerBacklog) reset() {
	lanes := map[string]*timerQueue{}
	for lane, q := range b.lanes {
		if q.busy {
			lanes[lane] = &timerQueue{lane: lane, busy: true}
		}
		if len(q.locked) > 0 {
			lanes[lane] = &timerQueue{lane: lane, busy: q.busy, locked: q.locked, more: true, from: q.locked[0].row.pos(), closed: true}
		}
	}
	b.lanes, b.turns, b.rows, b.refills, b.checks = lanes, nil, 0, nil, nil
	b.begin()
	for _, q := range lanes {
		if q.more {
			b.settle(q)
		}
	}
}

func (b *timerBacklog) begin() {
	b.sweep++
	b.at, b.last, b.over, b.started, b.ended, b.pages, b.back = timerPos{}, nil, false, false, false, 0, false
}

// goOn has a sweep that is over look for more: from the start if that is paid
// for, or for what has come due since.
func (b *timerBacklog) goOn() {
	if !b.over {
		return
	}
	if cost := b.pages * timerSweepEvery; b.credit >= cost {
		b.credit -= cost
		b.begin()
		return
	}
	b.over = false
}

func (b *timerBacklog) poll() {
	b.credit = min(b.credit+timerPollPages*timerSweepEvery, max(b.pages, timerPollPages)*timerSweepEvery)
	b.goOn()
	b.back = b.started
	for _, q := range b.lanes {
		if q.over != nil { // it begins again with the rows that were passed over
			from := q.over[0].pos()
			if q.more && q.from.at.Before(from.at) {
				from = q.from
			}
			q.rows, q.over, q.more, q.from, q.closed, q.waits = nil, nil, true, from, true, true
		}
		if q.waits {
			q.waits = false
			b.settle(q)
		}
	}
}

// settle puts a lane that has changed where it belongs.
func (b *timerBacklog) settle(q *timerQueue) {
	set := func(list *[]*timerQueue, is *bool, in bool) {
		switch {
		case in && !*is:
			*list = append(*list, q)
		case !in && *is:
			i := slices.Index(*list, q)
			*list = slices.Delete(*list, i, i+1)
		}
		*is = in
	}
	b.rows += len(q.rows) - q.counted
	q.counted = len(q.rows)
	known := !q.waits && q.head == ""
	set(&b.turns, &q.inTurns, known && len(q.rows) > 0)
	set(&b.refills, &q.inRefills, known && len(q.rows) == 0 && q.more)
	set(&b.checks, &q.inChecks, !q.waits && q.head != "")
	if known && len(q.rows) == 0 && !q.more && !q.busy && q.over == nil {
		b.locked -= len(q.locked)
		q.locked = nil
		delete(b.lanes, q.lane)
	} else {
		b.lanes[q.lane] = q
	}
}

func (b *timerBacklog) queue(lane string) *timerQueue {
	if q := b.lanes[lane]; q != nil {
		return q
	}
	return &timerQueue{lane: lane, sweep: b.sweep}
}

// next is the first of turns that can start a row, or -1.
func (b *timerBacklog) next() int {
	if b.running == b.slots {
		return -1
	}
	return b.first()
}

// first is next for who has a slot already.
func (b *timerBacklog) first() int {
	// No more are passed over than fire.
	return slices.IndexFunc(b.turns, func(q *timerQueue) bool { return !q.busy })
}

// take takes the first row of that lane, which then goes behind the others.
func (b *timerBacklog) take(i int) (row timerRow) {
	q := b.turns[i]
	row, q.rows = q.rows[0], q.rows[1:]
	row.over, q.busy = q.over, true
	if q.inTurns = false; i == 0 {
		b.turns[0], b.turns = nil, b.turns[1:]
	} else {
		b.turns = slices.Delete(b.turns, i, i+1)
	}
	b.settle(q)
	b.running++
	b.since++
	return row
}

// finished gives a lane back. If its row was lost, or may still be due, it
// waits for the poll. If nothing is left that was read, what has come due
// meanwhile is looked for without waiting for that.
func (b *timerBacklog) finished(row timerRow, lost bool) {
	b.running--
	q := b.queue(row.lane)
	q.busy = false
	if lost {
		q.had(row.key)
	} else if len(row.over) == 0 { // it was the first, so none before it is locked any more
		b.locked -= len(q.locked)
		q.locked = nil
	}
	b.settle(q)
	if !lost && len(b.turns)+len(b.refills)+len(b.checks) == 0 {
		b.goOn()
	}
}

// goesFirst notes for a lane that waits for the poll that row was not fired, since another
// one goes before it. What is due between the two is not known.
func (b *timerBacklog) goesFirst(row, before timerRow) {
	q := b.queue(row.lane)
	from := row.pos()
	if before.at.Before(from.at) {
		from = before.pos()
	}
	if !q.more || !q.from.at.Before(from.at) {
		q.more, q.from = true, from
	}
	q.head, q.closed = before.key, true
	b.settle(q)
}

// timerRead is one page of due rows, and what is needed to judge it, since
// timers start and end while it is read.
type timerRead struct {
	of     *timerBacklog
	with   *timerBacklog // whose sweep is at the same place and wants the page too
	lane   *timerQueue   // for a refill
	heads  []string      // for a check: the keys
	back   bool          // for a look back
	lanes  int64         // Client.widened when it was asked for
	counts bool          // for a sweep: if it comes to its end, it is counted how many rows are due
	from   timerPos
	before *timerPos // for a look back: where the sweep is

	ours   map[string]time.Time // what this runner fired since it began: the keys, and when they were due
	unsure map[string]bool      // lanes that lost a row since then

	rows           []timerRow
	next           *timerPos // where the page after it begins, if there is one
	due            int       // what was counted
	claimed        []timerRow
	held           []timerClaim
	early, resumed []timerClaim // rows that are due again, from before and after the page was read
	err            error
}

func (p *timerRead) sweeps() bool { return p.heads == nil && p.lane == nil && !p.back }

// wants says what to read next, if anything.
func (b *timerBacklog) wants() *timerRead {
	for i, kind := range b.order {
		if p := b.wantsOf(kind); p != nil {
			b.order = append(slices.Delete(b.order, i, i+1), kind)
			return p
		}
	}
	return nil
}

func (b *timerBacklog) wantsOf(kind int) *timerRead {
	switch {
	case kind == timerCheck && len(b.checks) > 0:
		p := &timerRead{of: b}
		for _, q := range b.checks[:min(len(b.checks), b.page)] {
			p.heads = append(p.heads, q.head)
		}
		return p
	case kind == timerBack && b.back:
		at := b.at
		return &timerRead{of: b, back: true, before: &at}
	case kind == timerRefill && len(b.refills) > 0 && b.room():
		return &timerRead{of: b, lane: b.refills[0], from: b.refills[0].from}
	case kind == timerSweep && b.sweeps():
		return &timerRead{of: b, from: b.at, counts: b.counts()}
	}
	return nil
}

// counts says whether the pages that the sweep has read may be more than what is due fills.
func (b *timerBacklog) counts() bool { return !b.ended && b.pages > 0 }

// room says whether more may be remembered.
func (b *timerBacklog) room() bool { return b.rows < b.few*b.laneRows }

// sweeps says whether the sweep is to go on.
func (b *timerBacklog) sweeps() bool {
	return !b.over && b.room() && (len(b.turns) < b.few || b.since >= timerSweepEvery)
}

// wants says which page to read next, if one is wanted and none is on its way.
func (r *timerRunner) wants() *timerRead {
	if r.reading != nil || r.stopped {
		return nil
	}
	r.relane()
	// The one that read last comes last.
	for i, b := range r.backlogs {
		if r.reading = b.wants(); r.reading != nil {
			r.backlogs = append(slices.Delete(r.backlogs, i, i+1), b)
			break
		}
	}
	p := r.reading
	if p == nil {
		return nil
	}
	for _, b := range r.backlogs {
		if p.sweeps() && b != p.of && b.sweeps() && b.at == p.from {
			p.with, p.counts = b, p.counts || b.counts()
		}
	}
	p.lanes, p.ours, p.unsure = r.widened, map[string]time.Time{}, map[string]bool{}
	for key, row := range r.firing {
		p.ours[key] = row.at
	}
	for _, row := range r.handed {
		p.ours[row.key] = row.at
	}
	return p
}

// read has that page read.
func (r *timerRunner) read(ctx context.Context) {
	p := r.wants()
	if p == nil {
		return
	}
	polls := p.heads != nil || p.back || p.sweeps() && !p.of.started
	r.c.goClocked(ctx, "timers", func(ctx context.Context) {
		defer func() { r.pages <- p }()
		defer r.c.caught(ctx, "reading the due timers", &p.err)
		p.err = r.c.readTimers(ctx, p, polls)
	})
}

// readTimers reads a page of due rows, then finds which lanes other processes
// are firing from. In this order a claim cannot slip between the two: a row
// claimed before the page is not in it, but is found by the second statement
// for as long as it fires, and one claimed after it is in the page, ahead of
// the rest of its lane, and is lost when this process tries to claim it. One that is given
// back between the two is found by neither. Then the claim of what is behind it fails, and
// says what goes first (timer_lane.go).
//
// On SQLite the first read of a poll begins with the claims whose process has
// gone: their rows are due again before the page is read, so they are in their
// old place.
func (c *Client) readTimers(ctx context.Context, p *timerRead, polls bool) (err error) {
	if polls {
		if _, p.early, err = c.sweepTimerHolds(ctx); err != nil {
			return err
		}
	}
	var args []any
	bind := func(arg any) string { args = append(args, arg); return "$" + strconv.Itoa(len(args)+1) } // after the service
	inOrder := c.timerOrder(`fire_at`, `key`)
	where := `fire_at <= now() ` + c.timerOrdered()
	if p.from != (timerPos{}) { // the beginning, and not a time: a deadline may be before Go's first
		where += `AND (` + inOrder + `) >= (` + c.timerOrder(bind(p.from.at), bind(p.from.key)) + `) `
	}
	switch {
	case p.heads != nil:
		args = nil
		where = `fire_at <= now() AND ` + c.oneOf("key", p.heads, bind)
	case p.before != nil:
		where += `AND (` + inOrder + `) < (` + c.timerOrder(bind(p.before.at), bind(p.before.key)) + `) `
		fallthrough
	default:
		where += `ORDER BY ` + inOrder + ` LIMIT ` + bind(p.of.page+1)
	}
	if p.rows, err = c.timerRows(ctx, where, args...); err != nil {
		return err
	}
	if len(p.rows) > p.of.page {
		next := p.rows[p.of.page].pos()
		p.next, p.rows = &next, p.rows[:p.of.page]
	} else if p.counts {
		if err = c.db.QueryRow(ctx, `SELECT count(*) FROM loom_timers WHERE service = $1 AND fire_at <= now()`, c.reg.Service).Scan(&p.due); err != nil {
			return err
		}
	}
	marked := timerClaimMark
	if c.pool == nil {
		marked = `fire_at`
	}
	until := c.timerSQL().until
	if p.claimed, err = c.timerRows(ctx, `fire_at > now() AND fire_at <= now() + make_interval(secs => $2)
		AND `+until+` IS NOT NULL AND `+until+` = `+marked, timerLease.Seconds()); err != nil {
		return err
	}
	p.held, p.resumed, err = c.sweepTimerHolds(ctx)
	return err
}

// relane has the runner forget what it knows if some timers share a lane since (Client.widen). That is once for each aggregate or record at
// most, and once for the retries. A row that fires stays in the lane it was in: the claim of the next one finds it all the same.
func (r *timerRunner) relane() {
	if widened := r.c.widened.Load(); widened != r.widened {
		r.widened = widened
		for _, b := range r.backlogs {
			b.reset()
		}
	}
}

// took takes in what was read.
func (r *timerRunner) took(p *timerRead) error {
	r.reading = nil
	if p.err != nil {
		// Without it nobody knows what others fire.
		r.stopped = true
		for _, b := range r.backlogs {
			b.reset()
		}
		return p.err
	}
	if r.relane(); p.lanes != r.widened { // its rows, or some, are not in their lanes any more: it is read again
		return nil
	}

	// Lanes that others fire from.
	had := func(lane, key string) {
		if _, own := p.ours[key]; own {
			return
		}
		b := r.backlogOf(lane)
		q := b.queue(lane)
		q.had(key)
		b.claimed(q, key)
		b.settle(q)
	}
	fires := map[string]bool{}
	for _, row := range p.claimed {
		had(row.lane, row.key)
	}
	for _, claim := range p.held {
		fires[claim.ID] = true
		if claim.Service == r.c.reg.Service {
			had(claim.Lane, claim.Key)
		}
	}

	b := p.of
	heads := map[string]timerRow{}   // for a check
	lanes := map[string][]timerRow{} // for a look back
	var order []string
	for _, row := range p.rows {
		if row.claim != "" && !fires[row.claim] {
			claim, here := heldHere(row.claim)
			fires[row.claim] = here && claim.Database == "" // a database without a file
		}
		b := b
		if p.with != nil && p.with.has(row.writes) {
			b = p.with
		}
		if !b.has(row.writes) || p.lane != nil && row.lane != p.lane.lane {
			continue
		}
		if at, own := p.ours[row.key]; own && at.Equal(row.at) {
			continue // started since it was read, or before
		}
		_, again := r.firing[row.key] // or due once more while it fires: its lease ran out, or it was armed again
		if again || fires[row.claim] || p.unsure[row.lane] {
			q := b.queue(row.lane)
			q.halt()
			q.passed(row)
			b.settle(q)
			continue
		}
		switch {
		case p.heads != nil:
			heads[row.key] = row
		case p.back:
			if lanes[row.lane] == nil {
				order = append(order, row.lane)
			}
			lanes[row.lane] = append(lanes[row.lane], row)
		case p.lane != nil:
			b.refill(p.lane, row)
		default:
			b.found(row)
		}
	}
	switch {
	case p.heads != nil:
		for _, q := range slices.Clone(b.checks) {
			if slices.Contains(p.heads, q.head) {
				b.checked(q, heads)
			}
		}
	case p.back:
		b.back = false
		for _, lane := range order {
			b.late(b.queue(lane), lanes[lane])
		}
		if p.next == nil {
			b.pages = min(b.pages, 1) // that is all there is before the sweep
		}
	case p.lane != nil:
		b.refilled(p.lane, p)
	default:
		b.sweptTo(p)
		if p.with != nil {
			p.with.sweptTo(p)
		}
	}

	for _, claim := range append(p.early, p.resumed...) {
		if claim.Service != r.c.reg.Service {
			continue
		}
		b := r.backlogOf(claim.Lane)
		q := b.queue(claim.Lane)
		if len(q.rows) == 0 || q.rows[0].key != claim.Key { // or it was read already
			q.had(claim.Key)
			q.waits = false
			b.settle(q)
		}
	}
	return nil
}

func (r *timerRunner) backlogOf(lane string) *timerBacklog {
	i := slices.IndexFunc(r.backlogs, func(b *timerBacklog) bool { return b.has(laneWrites(lane)) })
	return r.backlogs[i]
}

// checked goes on with a lane once it is known whether its head is due.
func (b *timerBacklog) checked(q *timerQueue, due map[string]timerRow) {
	row, ok := due[q.head]
	q.head = ""
	if ok && row.lane == q.lane && (!q.more || row.marked || !row.at.After(q.from.at)) {
		q.rows, q.closed = []timerRow{row}, true
	}
	b.settle(q)
	if ok && row.lane != q.lane && !row.at.After(b.at.at) {
		// Its key was armed again for another lane, behind the sweep.
		b.late(b.queue(row.lane), []timerRow{row})
	}
}

func (b *timerBacklog) sweptTo(p *timerRead) {
	b.started, b.since = true, 0
	if !b.ended { // or timers that come due one by one, and are found at the end, would put the next one off for good
		b.pages++
	}
	b.last = nil
	if p.next != nil {
		b.at = *p.next
		return
	}
	if b.counts() && p.counts {
		b.pages = min(b.pages, p.due/b.page+1)
	}
	b.over, b.ended = true, true
	if n := len(p.rows); n > 0 {
		b.last = &p.rows[n-1]
		b.at = b.last.pos()
	}
}

// found takes a row that the sweep has come to.
func (b *timerBacklog) found(row timerRow) {
	if b.last != nil && b.last.key == row.key && b.last.at.Equal(row.at) {
		return // where the sweep went on from
	}
	q := b.queue(row.lane)
	if q.sweep != b.sweep {
		// Its lane is known anew from here, unless a refill reads on for it. What
		// is remembered from before this row stays: the sweep has passed that
		// while it was not known what others fire.
		q.sweep = b.sweep
		if q.more {
			first := q.from
			if len(q.rows) > 0 {
				first = q.rows[0].pos()
			}
			if q.closed = !row.at.Before(first.at); !q.closed {
				q.rows, q.more = nil, false
			}
		} else {
			q.closed = false
			i := slices.IndexFunc(q.rows, func(known timerRow) bool { return known.key == row.key && known.at.Equal(row.at) })
			if i < 0 { // a new one: which of those due with it comes first is not known
				i = 0
				for i < len(q.rows) && !q.rows[i].at.After(row.at) {
					i++
				}
				if i > 0 {
					q.passed(row)
				}
			}
			q.rows = q.rows[:i]
		}
	}
	switch {
	case q.closed && q.more, q.closed && len(q.rows) > 0, q.waits, q.head != "", len(q.rows) >= b.laneRows:
		q.passed(row)
	default:
		q.closed = false
		row.lane = q.lane // one string for all of them
		q.rows = append(q.rows, row)
	}
	b.settle(q)
}

// refill takes a row that was read for its lane.
func (b *timerBacklog) refill(q *timerQueue, row timerRow) {
	if !q.waits && q.head == "" && len(q.rows) < b.laneRows {
		row.lane = q.lane
		q.rows = append(q.rows, row)
	}
}

// refilled notes how far that was. A page holds no more than is remembered.
func (b *timerBacklog) refilled(q *timerQueue, p *timerRead) {
	if p.unsure[q.lane] || q.waits || q.head != "" {
		return
	}
	if q.more = p.next != nil; q.more {
		q.from = *p.next
	}
	b.settle(q)
}

// late takes the rows of one lane that a look back has read.
func (b *timerBacklog) late(q *timerQueue, rows []timerRow) {
	switch first := rows[0]; {
	case len(q.rows) > 0:
		if first.at.Before(q.rows[0].at) {
			q.rows, q.more, q.from, q.closed = nil, true, first.pos(), true
		}
	case q.more, q.waits, q.head != "":
		q.passed(first)
	default:
		q.rows, q.sweep = rows, b.sweep
	}
	b.settle(q)
}
