package loom

import "context"

// fireDueTimers fires the first limit due timers of this moment and waits for
// them, for tests that drive the runner by hand.
func (c *Client) fireDueTimers(ctx context.Context, limit int) (fired int, err error) {
	r := c.newTimerRunner(limit)
	if err := r.fill(ctx); err != nil {
		return 0, err
	}
	r.more = false
	for started := len(r.firing); len(r.firing) > 0; {
		f := <-r.done
		delete(r.firing, f.row.key)
		delete(r.busy, f.row.lane)
		if f.err != nil {
			return fired, f.err
		}
		if !f.lost {
			fired++
		}
		if started < limit {
			if row, ok := r.next(); ok {
				r.start(ctx, row)
				started++
			}
		}
	}
	return fired, nil
}
