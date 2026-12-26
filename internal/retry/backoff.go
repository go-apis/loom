// Package retry calculates delays without scheduling or persisting attempts.
package retry

import (
	"math/rand/v2"
	"time"
)

// MaxStallBackoff caps how long a stalled projection waits between
// attempts at its failing event.
const MaxStallBackoff = 5 * time.Minute

// StallBackoff doubles from twice the poll interval per failed attempt,
// capped at MaxStallBackoff.
func StallBackoff(poll time.Duration, attempts int) time.Duration {
	if attempts < 1 {
		attempts = 1
	}
	d := poll
	for i := 0; i < attempts && d < MaxStallBackoff; i++ {
		d *= 2
	}
	return min(d, MaxStallBackoff)
}

// Jitter picks a delay in [floor, ceiling] for a durable reaction. The
// caller supplies a positive floor, a cap at least as large, and a one-based attempt.
func Jitter(floor, capDelay time.Duration, attempt int) time.Duration {
	return floor + rand.N(Ceiling(floor, capDelay, attempt)-floor+1)
}

// Ceiling is the longest delay that Jitter picks for an attempt.
func Ceiling(floor, capDelay time.Duration, attempt int) time.Duration {
	d := floor
	for i := 1; i < attempt && d < capDelay; i++ {
		d *= 2
	}
	return min(d, capDelay)
}
