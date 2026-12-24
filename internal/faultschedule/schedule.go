// Package faultschedule holds the script runner shared by loomtest and Loom's
// store-level tests.
package faultschedule

import (
	"cmp"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync/atomic"
	"time"
)

// Schedule runs a script on a logical clock. Callbacks receive the scheduled
// instant. They can drive a loop, send a real message to a test store, wait on
// a claimant's barrier, or reopen a fixture at an exact checkpoint.
// The runner advances Clock before each step and does not sleep.
type Schedule struct {
	seed  uint64
	clock Clock
	steps []step
	err   error
}

// Clock is shared by the schedule and its fixtures, including paused claimants.
type Clock struct {
	start  time.Time
	offset atomic.Int64
}

func (c *Clock) Now() time.Time { return c.start.Add(time.Duration(c.offset.Load())) }

func (s *Schedule) Clock() *Clock { return &s.clock }

type phase uint8

const (
	send phase = iota
	deliver
	checkpoint
)

type step struct {
	offset time.Duration
	phase  phase
	name   string
	copy   int
	run    func(time.Time) (string, error)
}

// New anchors a schedule at start and seeds the ordering of simultaneous
// message deliveries.
func New(seed uint64, start time.Time) *Schedule {
	return &Schedule{seed: seed, clock: Clock{start: start}}
}

// At runs a named checkpoint at start plus offset. Checkpoints at the same
// instant run in registration order, after that instant's deliveries.
func (s *Schedule) At(offset time.Duration, name string, run func(time.Time) error) {
	if offset < 0 || name == "" || run == nil {
		s.invalid(name, "checkpoint requires a nonnegative offset, name, and callback")
		return
	}
	s.steps = append(s.steps, step{offset: offset, phase: checkpoint, name: name, run: withoutResult(run)})
}

// Message sends a synthetic message at offset. Each delay is relative to
// that send and invokes the same delivery callback once. No delays drops the
// message, zero delivers without delay, and multiple delays duplicate it.
// A later send with a shorter delay can arrive first.
func (s *Schedule) Message(offset time.Duration, name string, run func(time.Time) error, delays ...time.Duration) {
	s.MessageResult(offset, name, withoutResult(run), delays...)
}

func withoutResult(run func(time.Time) error) func(time.Time) (string, error) {
	if run == nil {
		return nil
	}
	return func(at time.Time) (string, error) { return "", run(at) }
}

// MessageResult includes a nonempty delivery result in the execution trace.
func (s *Schedule) MessageResult(offset time.Duration, name string, run func(time.Time) (string, error), delays ...time.Duration) {
	if offset < 0 || name == "" || (len(delays) > 0 && run == nil) {
		s.invalid(name, "message requires a nonnegative offset, name, and a callback for deliveries")
		return
	}
	for _, delay := range delays {
		if delay < 0 || offset+delay < offset {
			s.invalid(name, "message delay is negative or overflows the schedule")
			return
		}
	}
	s.steps = append(s.steps, step{offset: offset, phase: send, name: name, copy: len(delays)})
	for i, delay := range delays {
		s.steps = append(s.steps, step{offset: offset + delay, phase: deliver, name: name, copy: i + 1, run: run})
	}
}

func (s *Schedule) invalid(name, reason string) {
	if s.err == nil {
		s.err = fmt.Errorf("fault schedule seed=%d step %q: %s", s.seed, name, reason)
	}
}

// Run executes in time order, stopping at the first callback error. Pass
// t.Logf for the seed and execution trace, or nil for a quiet run. Rebuild
// the same script with the same seed and fresh fixture state to replay it.
func (s *Schedule) Run(logf func(string, ...any)) error {
	if logf != nil {
		logf("fault schedule seed=%d start=%s", s.seed, s.clock.start.Format(time.RFC3339Nano))
	}
	if s.err != nil {
		return s.err
	}
	steps := slices.Clone(s.steps)
	slices.SortStableFunc(steps, func(a, b step) int {
		if order := cmp.Compare(a.offset, b.offset); order != 0 {
			return order
		}
		return cmp.Compare(a.phase, b.phase)
	})
	random := rand.New(rand.NewPCG(s.seed, 0))
	for first := 0; first < len(steps); first++ {
		if steps[first].phase != deliver {
			continue
		}
		last := first + 1
		for last < len(steps) && steps[last].phase == deliver && steps[last].offset == steps[first].offset {
			last++
		}
		random.Shuffle(last-first, func(i, j int) {
			steps[first+i], steps[first+j] = steps[first+j], steps[first+i]
		})
		first = last - 1
	}
	for _, step := range steps {
		s.clock.offset.Store(int64(step.offset))
		if logf != nil {
			step.log(logf)
		}
		if step.run != nil {
			result, err := step.run(s.clock.Now())
			if result != "" && logf != nil {
				logf("+%s result %q %s", step.offset, step.name, result)
			}
			if err != nil {
				return fmt.Errorf("fault schedule seed=%d at +%s %q: %w", s.seed, step.offset, step.name, err)
			}
		}
	}
	return nil
}

func (s step) log(logf func(string, ...any)) {
	switch s.phase {
	case send:
		if s.copy == 0 {
			logf("+%s drop %q", s.offset, s.name)
		} else {
			logf("+%s send %q (%d deliveries)", s.offset, s.name, s.copy)
		}
	case deliver:
		logf("+%s deliver %q copy %d", s.offset, s.name, s.copy)
	case checkpoint:
		logf("+%s checkpoint %q", s.offset, s.name)
	}
}
