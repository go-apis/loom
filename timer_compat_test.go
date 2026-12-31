package loom

import (
	"context"
	"strconv"
	"time"
)

// claimDueTimers claims up to limit due timers as the timer runner does
// (claimTimer), and leaves them claimed for the test to fire with fireClaimed,
// or to leave as a client that stopped would. On SQLite it gives each hold up
// with its file (timer_hold.go), so that, as on PostgreSQL, the lease alone
// decides who may fire the row: a test can stand for a replica that went
// quiet, or one that renews its claim (holdTick).
func (c *Client) claimDueTimers(ctx context.Context, limit int) ([]dueTimer, error) {
	rows, err := c.timerRows(ctx, `fire_at <= now() ORDER BY fire_at, key LIMIT `+strconv.Itoa(limit))
	if err != nil {
		return nil, err
	}
	var out []dueTimer
	for _, row := range rows {
		hold, err := c.holdTimer(ctx, row)
		if err != nil {
			return out, err
		}
		d, ok, err := c.claimTimer(ctx, row, hold, nil)
		if err != nil || !ok {
			hold.end(err == nil)
			if err != nil {
				return out, err
			}
			continue
		}
		hold.end(true)
		out = append(out, d)
	}
	return out, nil
}

// fireRetryInSlot fires a claimed durable retry, as the timer runner does.
func (c *Client) fireRetryInSlot(ctx context.Context, d dueTimer) error {
	return c.fireRetry(ctx, d)
}

// fireOwnRetry fires the durable retry under key if it is due, as the timer
// runner does (claimTimer, then fireClaimed), and answers when it is due
// again: zero once there is none. The last argument stands for what commits a
// dead letter, which a delivery now writes itself (runner_deadletter.go).
func (c *Client) fireOwnRetry(ctx context.Context, key string, _ func(context.Context, func(Tx) error) error) (time.Time, error) {
	for fired := false; ; fired = true {
		rows, err := c.timerRows(ctx, `key = $2 AND command_type = $3`, key, retryTimerType)
		if err != nil || len(rows) == 0 {
			return time.Time{}, err
		}
		row := rows[0]
		if fired || row.at.After(time.Now()) {
			return row.at, nil
		}
		hold, err := c.holdTimer(ctx, row)
		if err != nil {
			return row.at, err
		}
		d, ok, err := c.claimTimer(ctx, row, hold, nil)
		if err != nil || !ok {
			hold.end(err == nil)
			if err != nil {
				return row.at, err
			}
			continue // somebody else has it
		}
		if err := c.fireClaimed(ctx, d); err != nil {
			hold.end(c.releaseTimer(d))
			return row.at, err
		}
		hold.end(true)
	}
}
