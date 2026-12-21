// Package telemetry computes metrics from caller-owned observations.
package telemetry

import "time"

// HeadSample records the observed service log head at a point in time.
type HeadSample struct {
	At   time.Time
	Head int64
}

// Rate is the service-wide append rate over [bs, be) from the head
// samples: the last sample in the bucket against the one before it,
// provided that one is recent enough to describe this bucket. nil when
// the samples cannot say.
func Rate(heads []HeadSample, bs, be time.Time, slot time.Duration) *float64 {
	last := -1
	for i, h := range heads {
		if h.At.Before(be) && !h.At.Before(bs) {
			last = i
		}
	}
	if last < 1 {
		return nil
	}
	prev, cur := heads[last-1], heads[last]
	dt := cur.At.Sub(prev.At)
	if dt <= 0 || dt > 2*be.Sub(bs)+slot {
		return nil // a gap: the samples straddle unobserved time
	}
	r := float64(cur.Head-prev.Head) / dt.Seconds()
	return &r
}
