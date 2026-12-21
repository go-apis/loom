package loom

import (
	"sync"
	"sync/atomic"
)

// fanoutBufCap bounds the in-memory tail of the event log shared by all
// runners. Runners further behind than the buffer (catch-up after a skip
// streak, rebuilds) fall back to reading the log directly.
const fanoutBufCap = 1024

// runnerWake is one runner's registration with the fan-out reader: a
// cap-1 wake channel plus the event types it subscribes to (nil = all).
// kick is the operator's channel: a skip or rebuild cuts short a stalled
// runner's backoff, which ordinary wakes deliberately do not. resync
// tells the runner its checkpoint may have moved under it (a rebuild, a
// skip, a reset, a lease or generation handed over): it reads the row
// again before it trusts the position it holds in memory (runner_checkpoint.go).
type runnerWake struct {
	name     string
	ch       chan struct{}
	kick     chan struct{}
	interest map[string]bool
	resync   atomic.Bool
}

// wants reports whether any of the just-ingested types concern this
// runner. An unknown type set (nil/empty) wakes everyone — degraded to
// the old behavior, never worse.
func (rw *runnerWake) wants(types map[string]bool) bool {
	if rw.interest == nil || len(types) == 0 {
		return true
	}
	for t := range types {
		if rw.interest[t] {
			return true
		}
	}
	return false
}

// logFanout is the per-instance shared log tail. One reader goroutine
// (Client.runReader) ingests new events exactly once — instead of every
// runner re-reading and re-decrypting the same slice — and wakes exactly
// the runners whose subscriptions match, instead of the old single
// shared nudge that woke one arbitrary runner and left the rest to
// their poll tick.
type logFanout struct {
	mu      sync.Mutex
	buf     []*Event // ascending global_seq; decrypted; treated read-only
	head    int64    // highest seq the reader has ingested
	epoch   uint64   // invalidates reads already in flight during flush/reset
	base    int64    // all service events after base through head are buffered
	runners []*runnerWake
}

func (f *logFanout) register(name string, events []string) *runnerWake {
	rw := &runnerWake{name: name, ch: make(chan struct{}, 1), kick: make(chan struct{}, 1)}
	if len(events) > 0 {
		rw.interest = make(map[string]bool, len(events))
		for _, e := range events {
			rw.interest[e] = true
		}
	}
	f.mu.Lock()
	f.runners = append(f.runners, rw)
	f.mu.Unlock()
	return rw
}

func (f *logFanout) headSeq() int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.head
}

func (f *logFanout) setHead(seq int64) {
	f.mu.Lock()
	f.head, f.base, f.buf = seq, seq, nil
	f.epoch++
	f.mu.Unlock()
}

// ingest appends freshly-read events and returns their distinct types.
func (f *logFanout) readPosition() (int64, uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.head, f.epoch
}

func (f *logFanout) ingestRead(events []*Event, epoch uint64) (map[string]bool, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if epoch != f.epoch {
		return nil, false
	}
	return f.ingestLocked(events), true
}

func (f *logFanout) ingest(events []*Event) map[string]bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.ingestLocked(events)
}

func (f *logFanout) ingestLocked(events []*Event) map[string]bool {
	types := make(map[string]bool)
	for _, e := range events {
		f.buf = append(f.buf, e)
		f.head = e.GlobalSeq
		types[e.Type] = true
	}
	if n := len(f.buf) - fanoutBufCap; n > 0 {
		// Slide the window without copying it on every append. Appends
		// eventually exhaust the remaining capacity and copy the live tail
		// to a new allocation, releasing the old prefix. Never clear or
		// overwrite that prefix: a runner may still hold a tail from it.
		f.base = f.buf[n-1].GlobalSeq
		f.buf = f.buf[n:]
	}
	return types
}

// wake nudges every runner interested in the given types (nil = all).
func (f *logFanout) wake(types map[string]bool) {
	f.mu.Lock()
	runners := f.runners
	f.mu.Unlock()
	for _, rw := range runners {
		if rw.wants(types) {
			select {
			case rw.ch <- struct{}{}:
			default:
			}
		}
	}
}

// wakeAll wakes every runner and has each read its checkpoint row
// again: every caller is something that may have moved checkpoints
// (a rebuild, a reset, a lease or generation changing hands), not new
// events, which wake by type.
func (f *logFanout) wakeAll() {
	f.mu.Lock()
	runners := f.runners
	f.mu.Unlock()
	for _, rw := range runners {
		rw.resync.Store(true)
	}
	f.wake(nil)
}

// kickRunner ends one runner's stall backoff on this instance (other
// instances wait theirs out) and wakes it.
func (f *logFanout) kickRunner(name string) {
	f.mu.Lock()
	runners := f.runners
	f.mu.Unlock()
	for _, rw := range runners {
		if rw.name == name {
			rw.resync.Store(true)
			select {
			case rw.kick <- struct{}{}:
			default:
			}
		}
	}
}

// flush drops the buffered tail without moving head. Runners behind head
// fall back to direct log reads, which decrypt afresh. Required whenever
// the effective content of already-ingested events changes — shredding a
// stream's key redacts its PII, and buffered pre-shred plaintext must
// not out-live it (folds and rebuilds would resurrect it).
func (f *logFanout) flush() {
	f.mu.Lock()
	f.buf, f.base = nil, f.head
	f.epoch++
	f.mu.Unlock()
}

// tail returns buffered events with seq > afterSeq (up to limit) and
// whether the buffer covers afterSeq — false means the caller is too far
// behind and must read the log directly.
func (f *logFanout) tail(afterSeq int64, limit int) ([]*Event, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.buf) == 0 {
		// an empty buffer covers exactly the reader head: a runner at
		// head has nothing to read; anyone behind goes to the log.
		return nil, afterSeq >= f.head
	}
	if afterSeq < f.base {
		return nil, false
	}
	lo, hi := 0, len(f.buf)
	for lo < hi {
		mid := (lo + hi) / 2
		if f.buf[mid].GlobalSeq <= afterSeq {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	end := min(len(f.buf), lo+limit)
	return f.buf[lo:end:end], true
}
