package loomtest

import (
	"time"

	"github.com/go-apis/loom/internal/faultschedule"
)

// FaultSchedule is a seeded script of logical-time checkpoints and message
// deliveries. Construct one with [NewFaultSchedule].
type FaultSchedule struct {
	schedule *faultschedule.Schedule
}

// NewFaultSchedule starts a script at start. Use At for checkpoints such as
// taking a claim, releasing a barrier, or restarting a fixture. Use Message
// to drop a delivery or give it one or more delays. Deliveries that arrive
// together are ordered by seed. Run(t.Logf) prints the seed and trace.
func NewFaultSchedule(seed uint64, start time.Time) *FaultSchedule {
	return &FaultSchedule{schedule: faultschedule.New(seed, start)}
}

// Now returns the start before Run, or the instant of the most recent step.
// It can also serve as the clock for a mesh.Fake.
func (s *FaultSchedule) Now() time.Time { return s.schedule.Clock().Now() }

// At adds a checkpoint at the schedule's start plus offset. Checkpoints at
// the same instant run in registration order, after deliveries at that time.
func (s *FaultSchedule) At(offset time.Duration, name string, run func(time.Time) error) {
	s.schedule.At(offset, name, run)
}

// Message schedules a send at offset, with one delivery per delay. Delays
// are relative to the send. No delays drops the message, zero delivers it
// immediately, and multiple delays duplicate it.
func (s *FaultSchedule) Message(offset time.Duration, name string, deliver func(time.Time) error, delays ...time.Duration) {
	s.schedule.Message(offset, name, deliver, delays...)
}

// MessageResult is Message with a delivery callback whose nonempty result
// is printed in the trace. Return stable test data such as an inbox cursor.
func (s *FaultSchedule) MessageResult(offset time.Duration, name string, deliver func(time.Time) (string, error), delays ...time.Duration) {
	s.schedule.MessageResult(offset, name, deliver, delays...)
}

// Run executes the schedule without sleeping and stops at the first error.
// Pass t.Logf for a trace, or nil for a quiet run. To replay, use the same
// Go toolchain, seed, start time, and script with freshly initialized fixture
// state. Call Run from one goroutine at a time.
func (s *FaultSchedule) Run(logf func(string, ...any)) error {
	return s.schedule.Run(logf)
}
