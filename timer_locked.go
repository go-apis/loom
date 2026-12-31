package loom

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"time"
)

// On PostgreSQL a transaction can hold the row of a due timer locked for as long as it likes: one that has
// cancelled it or armed it again and is not done. The timers behind that one in its lane wait for it, to keep the order. But that
// transaction may itself wait for one of them, and then neither would ever end. v0.223.0 kept no such order and fired
// them at once. So they wait for timerLockedWait, and then the runner passes over that row, and fires what is behind it.
//
// The runner counts the time, from when it first found the row locked. It finds out when it cannot claim the first of
// a lane that is still there as it was read (lostTimer), and looks which rows of the lane are locked then. Each of them has a count of its own.
// They are looked at again at each poll, and a count ends once its row is not locked any more, or is gone, or was armed again. A row that is
// claimed is none of these: its command may be under way, so what is behind it waits (firstOf).
//
// Only the runner knows of this. Another client, or this one after a restart, counts from the start. SQLite has one writer, and no locked rows.

const (
	// timerLockedWait is how long a locked row holds up what is behind it.
	timerLockedWait = 30 * time.Second
	// timerLockedRows is how many of them are counted at most. What is behind one that is not has to wait for it.
	timerLockedRows = 500
)

// lockedTimer is a row that was found locked.
type lockedTimer struct {
	row    timerRow
	since  time.Time
	warned bool
}

// lostTimer notes why row could not be claimed: what goes before it, and if that is locked what else is, up to the first that is not.
func (c *Client) lostTimer(ctx context.Context, row timerRow, fired *timerFired) {
	fired.before = c.timerBefore(ctx, row)
	if before := fired.before; c.pool == nil || before == nil || len(row.over) == 0 && (before.key != row.key || !before.at.Equal(row.at)) {
		return // somebody else had it, and nothing of its lane is known to be locked
	}
	fired.locked, fired.free = c.lockedTimers(ctx, row)
}

// lockedTimers answers the first due row of a lane that can be locked, and those before it, which cannot: one more than are counted at
// most. It answers neither if a row of the lane is claimed, or if it could not look.
//
// It asks for the lock that the claim takes, FOR UPDATE: a row that somebody holds FOR SHARE is not free for that. So it has the free row locked for as
// long as the statement takes. A claim or another look that skipped it meanwhile would take it for one that somebody holds. So looks and claims
// of a lane take turns (laneLock).
func (c *Client) lockedTimers(ctx context.Context, row timerRow) (locked []timerRow, free *timerRow) {
	var args []any
	bind := func(arg any) string {
		args = append(args, arg)
		return "$" + strconv.Itoa(len(args)+1) // after the service
	}
	lane, err := c.ofLane(row.lane, bind, nil)
	if err != nil || lane.first == nil {
		return nil, nil
	}
	inOrder := c.timerOrder(`fire_at`, `key`)
	// Those that were ever claimed are in one part of the index, and the others in another.
	due := func(where, end string) string {
		part := func(of string) string {
			return `SELECT key, fire_at FROM (SELECT key, fire_at FROM loom_timers WHERE service = $1 AND ` + of + ` AND fire_at <= now()` + where + ` ORDER BY ` + inOrder + end + `) part`
		}
		return part(lane.marked) + ` UNION ALL ` + part(lane.waits)
	}
	none := ` AND (SELECT key FROM loom_timers WHERE service = $1 AND ` + lane.marked + ` AND ` + c.timerMarked() + ` AND fire_at > now() LIMIT 1) IS NULL`
	var first string
	err = c.db.QueryRow(c.inLaneLock(ctx, row), `SELECT key FROM (`+due(``, ` LIMIT 1 FOR UPDATE SKIP LOCKED`)+`) free WHERE true`+none+` ORDER BY `+inOrder+` LIMIT 1`,
		append([]any{c.reg.Service}, args...)...).Scan(&first)
	where := ``
	switch {
	case errors.Is(err, ErrNoRows): // all are locked, or one is claimed
	case err != nil:
		return nil, nil
	default:
		rows, err := c.timerRows(ctx, `key = $2 AND fire_at <= now()`, first)
		if err != nil || len(rows) == 0 || rows[0].lane != row.lane {
			return nil, nil // it has changed since
		}
		free = &rows[0]
		key := bind(free.key)
		where = ` AND key <> ` + key + ` AND (` + c.timerMarked() + ` OR (` + inOrder + `) < (` + c.timerOrder(bind(free.at), key) + `))`
	}
	locked, err = c.timerRows(ctx, `key = ANY(ARRAY(SELECT key FROM (`+due(where, ` LIMIT `+strconv.Itoa(timerLockedRows+1))+`) locked))`+none+ // with IN it may read the whole table
		` ORDER BY `+inOrder+` LIMIT `+strconv.Itoa(timerLockedRows+1), args...)
	if err != nil {
		return nil, nil
	}
	return locked, free
}

// overTimers is the condition that a row is one of those, still due when it was.
func overTimers(over []timerRow, bind func(any) string) string {
	keys, ats := make([]string, len(over)), make([]time.Time, len(over))
	for i, row := range over {
		keys[i], ats[i] = row.key, row.at
	}
	key := bind(keys)
	return `key = ANY(` + key + `::text[]) AND (key, fire_at) IN (SELECT * FROM unnest(` + key + `::text[], ` + bind(ats) + `::timestamptz[]))`
}

// meets notes the locked rows of a lane, and says whether each of them has been so for long enough.
func (b *timerBacklog) meets(q *timerQueue, rows []timerRow, now time.Time) (over bool) {
	known := map[string]lockedTimer{}
	for _, l := range q.locked {
		known[l.row.key] = l
	}
	b.locked -= len(q.locked)
	q.locked = nil
	over = len(rows) > 0
	for _, row := range rows {
		if b.locked == timerLockedRows {
			return false
		}
		l, ok := known[row.key]
		if !ok || !l.row.at.Equal(row.at) {
			l = lockedTimer{row: row, since: now}
		}
		q.locked = append(q.locked, l)
		b.locked++
		over = over && now.Sub(l.since) >= timerLockedWait
	}
	return over
}

// claimed ends the count of a row that somebody has claimed: so it was not locked. If the claim is given back it is due when it was.
func (b *timerBacklog) claimed(q *timerQueue, key string) {
	if i := slices.IndexFunc(q.locked, func(l lockedTimer) bool { return l.row.key == key }); i >= 0 {
		q.locked = slices.Delete(q.locked, i, i+1)
		b.locked--
	}
}

// passOver has a lane go on with the first row behind the locked ones, before any other lane: it had its turn with one of those. Until the
// next poll nothing is asked of these but that they still are locked (firstOf). Then the lane begins with them again.
func (b *timerBacklog) passOver(q *timerQueue, free timerRow) {
	q.waits, q.head, q.over = false, "", nil
	for _, l := range q.locked {
		q.over = append(q.over, l.row)
	}
	q.rows, q.more, q.from, q.closed = []timerRow{free}, true, free.pos(), true
	b.settle(q)
	if n := len(b.turns) - 1; q.inTurns && b.turns[n] == q {
		copy(b.turns[1:], b.turns[:n])
		b.turns[0] = q
	}
}

// locked takes in what a fire has said of the locked rows of its lane, and says whether the lane goes on behind them.
func (r *timerRunner) locked(b *timerBacklog, f timerFired) (goesOn bool) {
	q := b.queue(f.row.lane)
	if len(f.locked) == 0 && f.free == nil {
		if before := f.before; before != nil && (before.key != f.row.key || !before.at.Equal(f.row.at)) {
			b.claimed(q, before.key)
		}
		return false
	}
	if !b.meets(q, f.locked, r.c.clock.Now()) || f.free == nil || f.free.key == f.row.key {
		return false
	}
	for i := range q.locked {
		if l := &q.locked[i]; !l.warned {
			l.warned = true
			r.c.log.Warn("a timer is passed over, and later ones of its instance fire: another transaction holds its row locked",
				"key", l.row.key, "for", r.c.clock.Since(l.since).Round(time.Second))
		}
	}
	b.passOver(q, *f.free)
	return true
}
