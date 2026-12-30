package loom

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// A daily schedule is due at one UTC time of day (schema `every 1d at
// 06:30`, Client.Daily). Its row's fire_at is always such a time, its
// target, or the lease of the instance that has claimed it. Three things
// follow that an interval's schedule (schedules.go) does without:
//
//   - The next target is counted from the last one, not from when the tick
//     ended, so a late tick does not move those after it. Targets passed
//     while nothing ran are each ticked, oldest first, one a poll.
//   - A claim keeps its target in claimed_due, also when it is taken over
//     from an instance that died (claimDueTimers). So a tick that is tried
//     again has the time it had before.
//   - The claim is renewed while the tick runs, and checked before it
//     starts, so work longer than timerLease stays one instance's.

const day = 24 * time.Hour

// Daily calls fn once a day at the time at past midnight UTC, for as long
// as the service runs:
//
//	err := cli.Daily("ledger", 6*time.Hour+30*time.Minute, func(ctx context.Context) error {
//		due, _ := loom.TickTime(ctx) // 06:30 UTC of the day to close
//		return closeLedger(ctx, due)
//	})
//
// The first call is at the next such time after the deploy. A late call
// does not move the ones after it, and TickTime(ctx) is the time it was due.
// A day missed while the service was down is called for when it is back,
// oldest first: fn can return at once for a TickTime that is too old.
//
// One instance of the newest generation alive makes the call, however long
// it takes. An instance that dies in it, or loses the store before it could
// record the end, leaves the call to be made again with the same TickTime.
// Otherwise it is as Every: an error is logged, and the next call is the
// next day's. Call Daily before Start.
func (c *Client) Daily(name string, at time.Duration, fn func(ctx context.Context) error) error {
	if name == "" || fn == nil {
		return fmt.Errorf("loom: Daily wants a name and a function")
	}
	if at < 0 || at >= day || at%time.Microsecond != 0 {
		return fmt.Errorf("loom: Daily wants a time of day from 0 to under 24h in whole microseconds, got %s", at)
	}
	return c.addSchedule(&ScheduleDef{Name: name, Every: day, Daily: true, At: at, Run: fn})
}

// nextTarget is a daily schedule's first target after t.
func (s *ScheduleDef) nextTarget(t time.Time) time.Time {
	target := t.UTC().Truncate(day).Add(s.At)
	if !target.After(t) {
		target = target.Add(day)
	}
	return target
}

func (s *ScheduleDef) isTarget(t time.Time) bool {
	return t.UTC().Truncate(day).Add(s.At).Equal(t)
}

// ensureDaily is ensureSchedules for one daily schedule. A row that is
// there keeps its target, also one that is overdue: another instance may
// have moved it on since. Only a row that an interval or another time of day
// left goes to the next target, unless it is claimed: then its tick ends
// first.
func (c *Client) ensureDaily(ctx context.Context, s *ScheduleDef, key, ns, cmdType string, raw []byte, version int) error {
	now, err := c.agentClock(ctx, c.db)
	if err != nil {
		return err
	}
	next := s.nextTarget(now)
	if _, err := c.db.Exec(ctx, `
		INSERT INTO loom_timers (service, namespace, key, command_type, command, meta, fire_at, command_version)
		VALUES ($1,$2,$3,$4,$5,'{}',$6,$7)
		ON CONFLICT (service, key) DO UPDATE SET
			namespace = EXCLUDED.namespace,
			command_type = EXCLUDED.command_type,
			command = EXCLUDED.command,
			command_version = EXCLUDED.command_version`,
		c.reg.Service, ns, key, cmdType, raw, next, version); err != nil {
		return err
	}
	var fireAt time.Time
	var claimedUntil *time.Time
	if err := c.db.QueryRow(ctx, `SELECT fire_at, claimed_until FROM loom_timers WHERE service=$1 AND key=$2`,
		c.reg.Service, key).Scan(&fireAt, &claimedUntil); err != nil {
		return err
	}
	if claimedUntil != nil && claimedUntil.Equal(fireAt) {
		return nil
	}
	// more than a day past the next target is what a longer interval left
	if s.isTarget(fireAt) && !fireAt.After(next.Add(day)) {
		return nil
	}
	_, err = c.db.Exec(ctx, `UPDATE loom_timers SET fire_at=$4 WHERE service=$1 AND key=$2 AND fire_at=$3`,
		c.reg.Service, key, fireAt, next)
	return err
}

// fireDaily is fireSchedule for a daily schedule. tickErr is the work's
// failure, err what keeps the runner from going on.
func (c *Client) fireDaily(ctx context.Context, def *ScheduleDef, d dueTimer) (tickErr, err error) {
	var next time.Time
	if def.isTarget(d.dueAt) {
		held, work, release, err := c.holdTick(ctx, d, timerLease/3)
		if err != nil || !held {
			return nil, err
		}
		tickErr = c.tick(work, def, d)
		release()
		if tickErr != nil && ctx.Err() != nil {
			// for another instance to take now, with the same target
			c.settleTick(ctx, d, d.dueAt)
			return tickErr, ctx.Err()
		}
		next = def.nextTarget(d.dueAt)
	} else {
		// claimed under an interval or a time of day that it no longer has
		now, err := c.agentClock(ctx, c.db)
		if err != nil {
			return nil, err
		}
		next = def.nextTarget(now)
	}
	return tickErr, c.settleTick(ctx, d, next)
}

// heldTick is the row of a tick that this client still has claimed: $1 to
// $4 are heldTickArgs. It does not go by the lease's end, which moves.
const heldTick = `service=$1 AND key=$2 AND claimed_by=$3 AND claimed_due=$4 AND claimed_until=fire_at`

func (c *Client) heldTickArgs(d dueTimer, more ...any) []any {
	return append([]any{c.reg.Service, d.key, c.loopWorker, d.dueAt}, more...)
}

// settleTick ends a claim: the schedule is next due at next. It is written
// though ctx has ended, or work that is done would be done again.
func (c *Client) settleTick(ctx context.Context, d dueTimer, next time.Time) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	_, err := c.db.Exec(ctx, `
		UPDATE loom_timers SET fire_at=$5, claimed_by=NULL, claimed_until=NULL, claimed_due=NULL
		WHERE `+heldTick, c.heldTickArgs(d, next)...)
	return err
}

// extendTick has a claim run out only after timerLease from now. held is
// false when another instance has it.
func (c *Client) extendTick(ctx context.Context, d dueTimer) (held bool, err error) {
	now, err := c.agentClock(ctx, c.db)
	if err != nil {
		return false, err
	}
	tag, err := c.db.Exec(ctx, `UPDATE loom_timers SET fire_at=$5, claimed_until=$5 WHERE `+heldTick,
		c.heldTickArgs(d, now.Add(timerLease))...)
	return err == nil && tag.RowsAffected() > 0, err
}

// holdTick renews a claim, and then again every so often until release,
// which waits for that to end. held is false when the claim ran out before
// the tick's turn came and another instance took it. work is ctx, and ends
// if that happens later.
func (c *Client) holdTick(ctx context.Context, d dueTimer, every time.Duration) (held bool, work context.Context, release func(), err error) {
	if held, err = c.extendTick(ctx, d); err != nil || !held {
		return false, nil, nil, err
	}
	work, cancel := context.WithCancel(ctx)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-work.Done():
				return
			case <-t.C:
			}
			held, err := c.extendTick(work, d)
			if err == nil && !held {
				cancel()
				return
			}
			// After an error the lease still has another try in it.
		}
	}()
	return true, work, func() { close(stop); wg.Wait(); cancel() }, nil
}
