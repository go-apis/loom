package loomtest

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/replay"
)

// The record of a replay, and its parts. The replay of a captured instance is a
// trial, and all of this may change (Replay).
type (
	// ReplayRecord is part of a trial and may change. It is what a build did on a fixture: commands, deadlines,
	// effects, repairs, refused calls and failures, each in a fixed order.
	// Compare lists how two of them differ. What a replay leaves undone (Replay) is
	// missing from both, and so no difference. It holds command payloads and
	// effect results in plain text: treat it as you do the fixture.
	ReplayRecord     = replay.Record
	ReplayCommand    = replay.Command
	ReplayDeadline   = replay.Deadline
	ReplayEffect     = replay.Effect
	ReplayRepair     = replay.Repair
	ReplayFailure    = replay.Failure
	RefusedCall      = replay.Call
	ReplayDifference = replay.Difference
)

// Replay is a build at work on a captured instance. It is a trial and may change.
// Use it for debugging, in a store of its own, never in one that holds real data.
// These do not hold yet (docs/notes/instance-replay.md says what you see and what
// to do instead):
//
//   - What loom.Client.LoadFixture lists: a process can pass over new events,
//     instances that share a data key do not load together, a new dead letter can
//     get the ID of a dismissed one, and an erased field can fail to open.
//   - The release of a resource whose start was tried and made nothing can stay
//     undone, and then its replacement does not start.
//   - Items of a batch beyond the first 100 can stay pending if the store fails
//     twice in a row to note how one ended. Run again does them.
//
// Its time starts when the
// fixture was captured and moves only in Run. Every live call that goes
// through Loom is refused and counted: Once and OnceReconciled, Mesh, resource
// drivers, the bus, the hooks of Config, blob stores and key wrappers other
// than loom.LocalKeys, also those inside loom.MultiKeys. An effect that had settled returns its recorded result.
//
// Loom cannot refuse a call it does not see. Code of the registry that opens
// its own connection, or uses a client it was built with, makes real calls.
// Build the registry with substitutes for those.
type Replay struct {
	// Client reads the replay's store. It cannot be started. What it is told
	// to dispatch becomes part of the record.
	Client *loom.Client
	driver *replay.Driver
}

// OpenReplay is a trial and may change; Replay lists what does not hold yet.
//
// It loads f into the empty store that cfg names and opens cfg's
// build on it. It migrates the store. Use a disposable store: a file of the
// test's own, or a database made for it. A store that has a row in any of
// Loom's tables is refused before anything is written or created in it.
//
// cfg is the service's own configuration. Whatever in it calls outside is
// never called, but it must have the resource drivers and the keys that the
// registry needs, since a driver checks specs and loom.LocalKeys opens @pii
// fields without a call.
func OpenReplay(ctx context.Context, cfg loom.Config, f *loom.InstanceFixture) (*Replay, error) {
	c, d, err := replay.Open[loom.Config, loom.InstanceFixture, loom.Client](ctx, cfg, f)
	if err != nil {
		return nil, err
	}
	return &Replay{Client: c, driver: d}, nil
}

// Run is a trial and may change. A release of a resource and items of a batch can
// stay undone when it returns (Replay).
//
// It does all the work that comes due in the next span of the replay's time:
// projections, processes, timers, looks and batches, one after another and
// always in the same order. It ends at that time, with all of it done that does
// not fail, also what the last of it led to, but for those two. Zero does what is due now. The span is cut to
// whole microseconds, and a replay can go 292 years from the capture. What a look or a
// runner fails with is in the record, not in the error.
func (r *Replay) Run(ctx context.Context, span time.Duration) error { return r.driver.Run(ctx, span) }

// Now is the replay's time.
func (r *Replay) Now() time.Time { return r.driver.Now() }

// Record is what the build has done so far.
func (r *Replay) Record(ctx context.Context) (*ReplayRecord, error) { return r.driver.Record(ctx) }

// Close closes the client. A PostgreSQL pool stays the caller's.
func (r *Replay) Close(ctx context.Context) error { return r.Client.Close(ctx) }

// ReplayFixture is OpenReplay, Run for span, Record and Close. It is a trial and
// may change; Replay lists what does not hold yet.
func ReplayFixture(ctx context.Context, cfg loom.Config, f *loom.InstanceFixture, span time.Duration) (rec *ReplayRecord, err error) {
	r, err := OpenReplay(ctx, cfg, f)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, r.Close(context.WithoutCancel(ctx))) }()
	if err := r.Run(ctx, span); err != nil {
		return nil, fmt.Errorf("replaying: %w", err)
	}
	return r.Record(ctx)
}
