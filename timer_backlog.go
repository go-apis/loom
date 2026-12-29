package loom

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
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
// So the first sweep reads each due row once. A sweep from the start again has
// to be saved up for: timerSweepEvery fires pay for a page, and each poll gives
// timerPollPages. What is read for each timer that fires and for each poll
// therefore does not grow with the backlog. The price is that a row written late, due
// before more than a page of rows that cannot start, waits for that sweep.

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
	q.head = key
}

// timerBacklog is what is known of the due rows that share slots.
type timerBacklog struct {
	has   func(writes bool) bool // which rows are in it
	slots int
	few   int

	running int
	lanes   map[string]*timerQueue
	turns   []*timerQueue // those with rows. The first that can start is next
	rows    int           // how many those have
	refills []*timerQueue // those without that have more
	checks  []*timerQueue // those whose head may be due again

	sweep   int       // counts them
	at      timerPos  // where the next page of it begins
	last    *timerRow // the last row of the page before, if that page was the last
	over    bool      // it has read all that is due
	pages   int       // how many it has read
	since   int       // starts since the last one
	credit  int       // fires that a new sweep can be paid with
	back    bool      // a look back is due
	swept   bool      // the last read was the sweep's
	started bool      // a page of this sweep has been read
}

func newTimerBacklog(has func(bool) bool, slots, few int) *timerBacklog {
	b := &timerBacklog{has: has, slots: slots, few: few}
	b.reset()
	return b
}

// reset forgets all but which lanes are busy.
func (b *timerBacklog) reset() {
	lanes := map[string]*timerQueue{}
	for lane, q := range b.lanes {
		if q.busy {
			lanes[lane] = &timerQueue{lane: lane, busy: true}
		}
	}
	b.lanes, b.turns, b.rows, b.refills, b.checks = lanes, nil, 0, nil, nil
	b.begin()
}

func (b *timerBacklog) begin() {
	b.sweep++
	b.at, b.last, b.over, b.started, b.pages, b.back = timerPos{}, nil, false, false, 0, false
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
	if known && len(q.rows) == 0 && !q.more && !q.busy {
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
	q.busy = true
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
	}
	b.settle(q)
	if !lost && len(b.turns)+len(b.refills)+len(b.checks) == 0 {
		b.goOn()
	}
}

// timerRead is one page of due rows, and what is needed to judge it, since
// timers start and end while it is read.
type timerRead struct {
	of     *timerBacklog
	with   *timerBacklog // whose sweep is at the same place and wants the page too
	lane   *timerQueue   // for a refill
	heads  []string      // for a check: the keys
	back   bool          // for a look back
	from   timerPos
	before *timerPos // for a look back: where the sweep is

	ours   map[string]time.Time // what this runner fired since it began: the keys, and when they were due
	unsure map[string]bool      // lanes that lost a row since then

	rows           []timerRow
	next           *timerPos // where the page after it begins, if there is one
	claimed        []timerRow
	held           []timerClaim
	early, resumed []timerClaim // rows that are due again, from before and after the page was read
	err            error
}

func (p *timerRead) sweeps() bool { return p.heads == nil && p.lane == nil && !p.back }

// wants says what to read next, if anything.
func (b *timerBacklog) wants() *timerRead {
	if n := min(len(b.checks), timerPage); n > 0 {
		p := &timerRead{of: b}
		for _, q := range b.checks[:n] {
			p.heads = append(p.heads, q.head)
		}
		return p
	}
	if b.back {
		at := b.at
		return &timerRead{of: b, back: true, before: &at}
	}
	sweep := b.sweeps()
	if len(b.refills) > 0 && b.room() && (b.swept || !sweep) {
		return &timerRead{of: b, lane: b.refills[0], from: b.refills[0].from}
	}
	if sweep {
		return &timerRead{of: b, from: b.at}
	}
	return nil
}

// room says whether more may be remembered.
func (b *timerBacklog) room() bool { return b.rows < b.few*timerLaneRows }

// sweeps says whether the sweep is to go on.
func (b *timerBacklog) sweeps() bool {
	return !b.over && b.room() && (len(b.turns) < b.few || b.since >= timerSweepEvery)
}

// wants says which page to read next, if one is wanted and none is on its way.
func (r *timerRunner) wants() *timerRead {
	if r.reading != nil || r.stopped {
		return nil
	}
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
			p.with = b
		}
	}
	p.ours, p.unsure = map[string]time.Time{}, map[string]bool{}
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
		p.err = r.c.readTimers(ctx, p, polls)
	})
}

// readTimers reads a page of due rows, then finds which lanes other processes
// are firing from. In this order a claim cannot slip between the two: a row
// claimed before the page is not in it, but is found by the second statement
// for as long as it fires, and one claimed after it is in the page, ahead of
// the rest of its lane, and is lost when this process tries to claim it.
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
	where, args := `fire_at <= now() AND (fire_at, key) >= ($2, $3) `, []any{p.from.at, p.from.key, timerPage + 1}
	switch {
	case p.heads != nil && c.pool != nil:
		where, args = `fire_at <= now() AND key = ANY($2)`, []any{p.heads}
	case p.heads != nil:
		heads, err := json.Marshal(p.heads)
		if err != nil {
			return err
		}
		where, args = `fire_at <= now() AND key IN (SELECT value FROM json_each($2))`, []any{string(heads)}
	case p.before != nil:
		where += `AND (fire_at, key) < ($5, $6) `
		args = append(args, p.before.at, p.before.key)
		fallthrough
	default:
		where += `ORDER BY fire_at, key LIMIT $4`
	}
	if p.rows, err = c.timerRows(ctx, where, args...); err != nil {
		return err
	}
	if len(p.rows) > timerPage {
		next := p.rows[timerPage].pos()
		p.next, p.rows = &next, p.rows[:timerPage]
	}
	marked := `meta->>'` + timerClaimed + `' = ` + timerClaimMark
	if c.pool == nil {
		marked = `meta->>'` + timerClaimed + `' = fire_at`
	}
	if p.claimed, err = c.timerRows(ctx, `fire_at > now() AND fire_at <= now() + make_interval(secs => $2)
		AND meta->>'`+timerClaimed+`' IS NOT NULL AND `+marked, timerLease.Seconds()); err != nil {
		return err
	}
	p.held, p.resumed, err = c.sweepTimerHolds(ctx)
	return err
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

	// Lanes that others fire from.
	had := func(lane, key string) {
		if _, own := p.ours[key]; own {
			return
		}
		b := r.backlogOf(lane)
		q := b.queue(lane)
		q.had(key)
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
		b.swept = false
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
	writes := strings.HasPrefix(lane, `["command"`) // timerLane
	i := slices.IndexFunc(r.backlogs, func(b *timerBacklog) bool { return b.has(writes) })
	return r.backlogs[i]
}

// checked goes on with a lane once it is known whether its head is due.
func (b *timerBacklog) checked(q *timerQueue, due map[string]timerRow) {
	row, ok := due[q.head]
	q.head = ""
	if ok && row.lane == q.lane && (!q.more || !row.at.After(q.from.at)) {
		q.rows, q.closed = []timerRow{row}, true
	}
	b.settle(q)
}

func (b *timerBacklog) sweptTo(p *timerRead) {
	b.swept, b.started, b.since = true, true, 0
	b.pages++
	b.last = nil
	if p.next != nil {
		b.at = *p.next
		return
	}
	b.over = true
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
	case q.closed && q.more, q.closed && len(q.rows) > 0, q.waits, q.head != "", len(q.rows) >= timerLaneRows:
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
	if !q.waits && q.head == "" && len(q.rows) < timerLaneRows {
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
