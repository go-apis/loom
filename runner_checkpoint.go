package loom

import (
	"context"
	"sync"
	"time"
)

// A runner writes its checkpoint only when it matters.
//
// Every projection and process reads the whole of its service's log and
// applies a few types of it. Passing the rest used to cost a checkpoint
// write per step, and a step per event once events came a few at a time:
// one runsheet e2e shard sent 4.07M statements for ~19.5k events, ~46
// checkpoint writes an event and 89% of everything Postgres did
// (2026-11-21, pg_stat_statements). skip.go had already made a long run
// of ignored events one write; this makes the trickle cheap too.
//
// A runner now holds its position in memory (runnerPos), and its row is
// written:
//
//   - by the runner, with every event it applies (a projection's fold, a
//     process's reaction), as before: what it applied is never
//     re-applied; and once when it has no row yet;
//   - by the client's checkpoint flusher, for the position a runner has
//     reached by passing events it does not subscribe to: every
//     Config.CheckpointEvery (one second by default) it writes every
//     runner's unwritten position in one statement, so a runner's row
//     moves at most once a CheckpointEvery while it passes events, and
//     reaches where the runner stopped within one of it going idle. The
//     same statement reads every runner's row back.
//
// Parity. The row only ever holds a sequence S such that every
// subscribed event at or before S was applied (handled, parked or handed
// to a durable retry): the in-memory position runs ahead of the row only
// over events the runner does not subscribe to, because applying an
// event writes the row at it. A crash between writes restarts from the
// row and re-passes those events, which it would pass anyway; no handler
// runs twice.
//
// Every write is conditional on the row still holding what the runner
// last wrote or read (passCheckpoint, flushCheckpoints): a rebuild, an
// operator's skip, a rewind, a reset or another instance's step that
// moved the row makes the write miss, and the runner reads the row again
// instead of overwriting it. A projection's fold commits only with that
// write, so a fold from a stale position rolls back. On this instance
// those movers also say so at once (runnerWake.resync); the flusher's
// read of every row catches the ones elsewhere within a CheckpointEvery.
//
// Liveness bound, for anything that reads loom_checkpoints to tell a
// moving runner from a stopped one (runsheet's platform watchdog, its
// /ops/runners, loom's own lag gauge): a running runner's row is at most
// CheckpointEvery (plus the step it is in) behind the position it has
// reached, and it lags only over events the runner does not subscribe
// to. A row that has not reached the head a few seconds after the log
// stopped moving is a runner that has stopped. A reader that needs a
// runner to have applied everything up to some sequence asks
// AwaitProjection or RunnersBehind, which count only the events each
// runner subscribes to and so are not slowed by the bound.
//
// An idle step costs nothing when the runner knows where it is and the
// fan-out says there is nothing new, and one statement, with no
// transaction, when it does not know (probeCheckpoint): its lock, its
// checkpoint and whether any event lies past it.

// checkpointEvery is Config.CheckpointEvery's default.
const checkpointEvery = time.Second

// runnerPos is one runner's position. mu is held by the runner for the
// whole of each step and by the flusher while it writes and reads the
// row for it, so the two never write the row at once; the flusher only
// tries it, and leaves a runner in a step to the next flush. rw.resync
// is set by other goroutines, and is atomic.
type runnerPos struct {
	mu     sync.Mutex
	runner string
	rw     *runnerWake

	known     bool  // seq and persisted are trusted; false reads the row first
	seq       int64 // how far the runner has got
	persisted int64 // what the row holds, as this runner last wrote or read it
	exists    bool  // the row exists
	touched   int64 // the event that another leader of a process has come to, as the flusher last read it
}

func newRunnerPos(runner string, rw *runnerWake) *runnerPos {
	return &runnerPos{runner: runner, rw: rw}
}

// begin starts a step: a resync asked for since the last one forgets the
// position, so the step reads the row.
func (p *runnerPos) begin() {
	if p.rw != nil && p.rw.resync.Swap(false) {
		p.known = false
	}
}

// forget makes the next step read the row: the runner is no longer sure
// where it is (an error, a write that missed, a lease or generation
// lost, a row somebody else moved).
func (p *runnerPos) forget() { p.known = false }

// dirty is a position the row does not hold yet.
func (p *runnerPos) dirty() bool { return p.known && p.exists && p.seq != p.persisted }

// adopt takes the row as read: a row other than the one this runner
// last knew (or a runner that knew none) moves the position to it.
func (p *runnerPos) adopt(seq int64, exists bool) {
	if !p.known || seq != p.persisted || exists != p.exists {
		p.seq = seq
	}
	p.persisted, p.exists, p.known = seq, exists, true
}

// wrote records a write of the row at seq.
func (p *runnerPos) wrote(seq int64) {
	p.seq, p.persisted, p.exists, p.known = seq, seq, true, true
}

// track registers a runner's position with the flusher.
func (c *Client) track(pos *runnerPos) *runnerPos {
	c.posMu.Lock()
	c.positions = append(c.positions, pos)
	c.posMu.Unlock()
	return pos
}

// lookCheckpoint reads the row when the runner does not know where it
// is (probeCheckpoint) and answers whether the step should go on to read
// events. A projection's look that finds its lock held, or any look that
// finds nothing past the runner's position, ends the step idle.
func (c *Client) lookCheckpoint(ctx context.Context, pos *runnerPos, lock bool) (bool, error) {
	if pos.known {
		return true, nil
	}
	locked, seq, exists, more, err := c.probeCheckpoint(ctx, c.db, pos, lock)
	if err != nil {
		pos.forget()
		return false, err
	}
	if !locked {
		return false, nil
	}
	pos.adopt(seq, exists)
	if !more {
		return false, c.idle(ctx, pos)
	}
	return true, nil
}

// idle ends a step with nothing to read. A runner with no row gets one
// now (idle, but alive, is how runLogLoop tells a runner with nothing to
// do from one that never ran); the flusher writes any other position.
func (c *Client) idle(ctx context.Context, pos *runnerPos) error {
	if !pos.known || pos.exists {
		return nil
	}
	_, err := c.persist(ctx, c.db, pos, pos.seq)
	return err
}

// passed moves the in-memory position over events the runner does not
// subscribe to; the flusher writes it.
func (c *Client) passed(ctx context.Context, pos *runnerPos, to int64) (bool, error) {
	pos.seq = to
	if !pos.exists {
		return c.persist(ctx, c.db, pos, to)
	}
	return true, nil
}

// persist writes the row at seq, from where this runner last left it
// (passCheckpoint). A miss or an error forgets the position.
func (c *Client) persist(ctx context.Context, q executor, pos *runnerPos, seq int64) (bool, error) {
	return c.persistBy(ctx, q, pos, seq, passCheckpoint)
}

func (c *Client) persistBy(ctx context.Context, q executor, pos *runnerPos, seq int64,
	pass func(ctx context.Context, q executor, service, runner string, from, to int64) (bool, error)) (bool, error) {
	moved, err := pass(ctx, q, c.reg.Service, pos.runner, pos.persisted, seq)
	if err != nil || !moved {
		pos.forget()
		return false, err
	}
	pos.wrote(seq)
	return true, nil
}
