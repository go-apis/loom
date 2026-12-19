package solo

import (
	"context"
	"fmt"
	"sync"

	"github.com/go-apis/loom"

	"github.com/go-apis/loom/internal/e2e/solo/loomgen"
)

// Recorder stands in for an external side effect. Tests script its
// failures to prove the effect journal's call-once discipline.
var Recorder = &FakeRecorder{}

type FakeRecorder struct {
	mu    sync.Mutex
	Calls int // capture invocations that reached the "provider"
}

func (r *FakeRecorder) Record(id string) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.Calls++
	return "rec_" + id, nil
}

// CallsN reads the record count under the lock (tests poll it).
func (r *FakeRecorder) CallsN() int { r.mu.Lock(); defer r.mu.Unlock(); return r.Calls }

func (r *FakeRecorder) Reset() { r.mu.Lock(); r.Calls = 0; r.mu.Unlock() }

// stateMu guards the scripted-failure counter and the recorded receipt:
// the reactor goroutine writes them while a test polls.
var (
	stateMu              sync.Mutex
	failReactAfterRecord int
	lastReceipt          string
)

// SetFailReactAfterRecord scripts the reaction to fail N times after the
// record call — retries must replay the journaled receipt.
func SetFailReactAfterRecord(n int) { stateMu.Lock(); failReactAfterRecord = n; stateMu.Unlock() }

// ResetReactions clears the scripted state between independent test runs.
func ResetReactions() {
	stateMu.Lock()
	failReactAfterRecord, lastReceipt = 0, ""
	stateMu.Unlock()
}

// LastReceipt is what the reaction last saw.
func LastReceipt() string { stateMu.Lock(); defer stateMu.Unlock(); return lastReceipt }

// RecordOnFinish implements loomgen.RecordOnFinishReactions. Yours to edit.
type RecordOnFinish struct{}

func (h *RecordOnFinish) OnJobFinished(ctx context.Context, evt *loom.Event, data *loomgen.JobFinished) ([]loom.Command, error) {
	receipt, err := loom.Once(ctx, "record_finish", func(ctx context.Context) (string, error) {
		return Recorder.Record(evt.AggregateID.String())
	})
	if err != nil {
		return nil, err
	}
	stateMu.Lock()
	if failReactAfterRecord > 0 {
		failReactAfterRecord--
		stateMu.Unlock()
		return nil, fmt.Errorf("scripted post-record failure")
	}
	lastReceipt = receipt
	stateMu.Unlock()
	return nil, nil
}
