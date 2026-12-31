package loom

import "context"

// fireDueTimers fires the first limit due timers of this moment and waits for
// them, for loomtest's stepper and for tests that drive the runner by hand.
func (c *Client) fireDueTimers(ctx context.Context, limit int) (fired int, err error) {
	r := c.newTimerRunner(limit)
	if err := r.fillAll(ctx); err != nil {
		return 0, err
	}
	r.stopped = true // nothing that comes due meanwhile
	for started := len(r.firing); len(r.firing) > 0; {
		f := <-r.done
		r.finished(f)
		if f.next != nil {
			continue
		}
		if f.err != nil {
			return fired, f.err
		}
		if !f.lost {
			fired++
		}
		if started < limit {
			r.stopped = false
			row, ok := r.next()
			r.stopped = true
			if ok {
				r.start(ctx, row)
				started++
			}
		}
	}
	return fired, nil
}
