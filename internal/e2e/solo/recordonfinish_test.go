package solo

import "testing"

func TestResetReactionsClearsScriptAndReceipt(t *testing.T) {
	stateMu.Lock()
	failReactAfterRecord = 3
	lastReceipt = "receipt from a previous run"
	stateMu.Unlock()
	ResetReactions()
	stateMu.Lock()
	defer stateMu.Unlock()
	if failReactAfterRecord != 0 || lastReceipt != "" {
		t.Fatalf("stale fixture state: failures=%d receipt=%q", failReactAfterRecord, lastReceipt)
	}
}
