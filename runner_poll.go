package loom

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// runLogLoop drives one checkpointed reader: catch up, then sleep until
// the fan-out reader wakes it (typed: only when events it subscribes to
// were ingested) or its poll tick fires (the LISTEN-failure safety net).
// Steps pass through the client-wide semaphore so a burst of runners
// can't saturate small pools and starve Dispatch (see
// Config.StepConcurrency).
//
// A failing runner is loud but not noisy: `runner step failed` logs at
// most once a minute per runner, carrying the failures since the last
// line, and a stalled projection (stallError) sleeps a backoff derived
// from its attempts instead of retrying on every wake — only an
// operator's skip or rebuild (kick) cuts that short. A runner whose
// checkpoint row still doesn't exist one poll after it started is
// logged as `runner never checkpointed`, under the same ceiling.
func (c *Client) runLogLoop(ctx context.Context, runner string, poll time.Duration, rw *runnerWake, step func(ctx context.Context) (int, error)) {
	// wait is how long the runner sleeps before it steps unwoken
	// (idleWait); a wake steps it at once whatever wait is
	wait := poll
	t := time.NewTimer(wait)
	defer t.Stop()
	boundedStep := func(ctx context.Context) (int, error) {
		select {
		case c.stepSem <- struct{}{}:
			defer func() { <-c.stepSem }()
			return step(ctx)
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	started := time.Now()
	checkpointed := false
	failed := logLimiter{every: time.Minute}
	silent := logLimiter{every: time.Minute}
	for {
		var backoff time.Duration
		busy := false
		for {
			n, err := boundedStep(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				attrs := []any{"runner", runner, "error", err}
				var stall *stallError
				if errors.As(err, &stall) {
					backoff = stallBackoff(poll, stall.attempts)
					attrs = append(attrs, "failing_seq", stall.seq, "attempts", stall.attempts, "backoff", backoff.String())
				}
				if count, ok := failed.allow(time.Now()); ok {
					c.log.ErrorContext(ctx, "runner step failed", append(attrs, "failures", count)...)
				}
				busy = true
				break
			}
			if n == 0 {
				break
			}
			busy = true
		}
		wait = idleWait(wait, poll, c.runnerIdlePoll, busy)
		if !checkpointed && time.Since(started) >= poll {
			if _, exists, err := checkpointRow(ctx, c.db, c.reg.Service, runner); err == nil {
				if exists {
					checkpointed = true
				} else if count, ok := silent.allow(time.Now()); ok {
					c.log.ErrorContext(ctx, "runner never checkpointed", "runner", runner,
						"started", started, "checks", count)
				}
			}
		}
		if backoff > 0 {
			select {
			case <-ctx.Done():
				return
			case <-rw.kick:
			case <-time.After(backoff):
			}
			continue
		}
		if !t.Stop() {
			select {
			case <-t.C:
			default:
			}
		}
		t.Reset(wait)
		select {
		case <-ctx.Done():
			return
		case <-rw.ch:
			wait = poll
		case <-rw.kick:
			wait = poll
		case <-t.C:
		}
	}
}

// idleWait is a log runner's next unwoken sleep: poll after a round
// with work or an error, otherwise the last sleep doubled, up to
// idleMax (Config.RunnerIdlePoll). With idleMax at or under poll every
// sleep is poll, which is Start's behaviour without the knob.
func idleWait(last, poll, idleMax time.Duration, busy bool) time.Duration {
	if busy || idleMax <= poll {
		return poll
	}
	next := last * 2
	if next < poll {
		next = poll
	}
	if next > idleMax {
		next = idleMax
	}
	return next
}

// logLimiter lets a repeating log line through at most once per every,
// counting the occurrences in between (the one let through included).
// Each runner loop owns its own, so the ceiling is per runner.
type logLimiter struct {
	every time.Duration
	last  time.Time
	count int
}

func (l *logLimiter) allow(now time.Time) (int, bool) {
	l.count++
	if !l.last.IsZero() && now.Sub(l.last) < l.every {
		return 0, false
	}
	n := l.count
	l.last, l.count = now, 0
	return n, true
}

// maxStallBackoff caps how long a stalled projection waits between
// attempts at its failing event.
const maxStallBackoff = 5 * time.Minute

// stallBackoff doubles from twice the poll interval per failed attempt,
// capped at maxStallBackoff.
func stallBackoff(poll time.Duration, attempts int) time.Duration {
	if attempts < 1 {
		attempts = 1
	}
	d := poll
	for i := 0; i < attempts && d < maxStallBackoff; i++ {
		d *= 2
	}
	return min(d, maxStallBackoff)
}

// stallError is a projection step that halted on one event: the
// checkpoint sits before seq, and the stall is recorded on its row.
type stallError struct {
	runner   string
	seq      int64
	attempts int
	err      error
}

func (e *stallError) Error() string {
	return fmt.Sprintf("%s stalled at seq %d (attempt %d): %v", e.runner, e.seq, e.attempts, e.err)
}

func (e *stallError) Unwrap() error { return e.err }

// runReader is the single per-instance log reader behind logFanout: it
// ingests each new event exactly once (previously every runner re-read
// and re-decrypted the same slice) and issues typed wake-ups. Its poll
// tick is the LISTEN-failure safety net, like every other runner's.
func (c *Client) runReader(ctx context.Context, poll time.Duration) {
	t := time.NewTicker(poll)
	defer t.Stop()
	for {
		for {
			after, epoch := c.fan.readPosition()
			events, err := c.readLog(ctx, c.db, after, logBatch)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				c.log.ErrorContext(ctx, "log reader failed", "error", err)
				break
			}
			if len(events) == 0 {
				break
			}
			types, accepted := c.fan.ingestRead(events, epoch)
			if !accepted {
				continue
			} // a flush invalidated this in-flight read
			c.fan.wake(types)
			if len(events) < logBatch {
				break
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-c.readerNudge:
		case <-t.C:
		}
	}
}

// readEvents serves a runner's next batch: from the shared buffer when
// it covers the runner's checkpoint, straight from the log otherwise
// (catch-up after skipped wakes, rebuilds). Buffered events are shared
// pointers, pre-decrypted but undecoded — callers treat them as read-only
// and decode their own subscribed types with decodeEvent.
//
// q is where a direct read runs: a projection step passes its own
// transaction, so the step never holds one connection while waiting for
// a second (see Config.StepConcurrency).
func (c *Client) readEvents(ctx context.Context, q querier, afterSeq int64, limit int) ([]*Event, error) {
	if evts, ok := c.fan.tail(afterSeq, limit); ok {
		return evts, nil
	}
	return c.readLog(ctx, q, afterSeq, limit)
}
