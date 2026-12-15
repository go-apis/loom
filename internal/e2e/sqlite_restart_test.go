package e2e_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e/solo"
	"github.com/go-apis/loom/internal/e2e/solo/loomgen"
	"github.com/go-apis/loom/loomtest"
)

// TestAServiceRestartsOnItsSQLiteFile is acceptance check 2: a service
// stopped and restarted on the same SQLite file picks its loop and its
// durable retries back up across the restart — the due timer fires
// exactly once, and the journaled effect it drives is never repeated.
func TestAServiceRestartsOnItsSQLiteFile(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	path := loomtest.SQLitePath(t)

	origFinishAfter := solo.FinishAfter
	solo.FinishAfter = 30 * time.Millisecond
	t.Cleanup(func() { solo.FinishAfter = origFinishAfter })
	solo.Recorder.Reset()
	solo.SetFailReactAfterRecord(0)
	t.Cleanup(func() { solo.SetFailReactAfterRecord(0) })

	lamp := loom.CommandBase{Namespace: "default", AggregateID: uuid.New()}
	job := loom.CommandBase{Namespace: "default", AggregateID: uuid.New()}

	// client 1: light the lamp, start the job, and script its finish
	// reaction to keep failing after it journals the effect — in
	// process first, then durably, same shape as TestEffectJournal
	// (effects_test.go) and captureonpaid.go's fixture.
	ctx1, cancel1 := context.WithCancel(ctx)
	cli1, err := loom.New(loom.Config{SQLitePath: path, Registry: solo.NewRegistry()})
	if err != nil {
		t.Fatal(err)
	}
	if err := cli1.Migrate(ctx1); err != nil {
		t.Fatal(err)
	}
	if err := cli1.Start(ctx1, 20*time.Millisecond); err != nil {
		t.Fatal(err)
	}

	if err := cli1.Dispatch(ctx1, &loomgen.LightLamp{CommandBase: lamp}); err != nil {
		t.Fatal(err)
	}

	solo.SetFailReactAfterRecord(50) // never naturally recovers while client 1 runs

	if err := cli1.Dispatch(ctx1, &loomgen.StartJob{CommandBase: job}); err != nil {
		t.Fatal(err)
	}

	waitFor(t, ctx, "the loop to look at the lamp", func() bool {
		return solo.LampLooks(lamp.AggregateID.String()) >= 1
	})
	waitFor(t, ctx, "the finish reaction to journal its effect and then keep failing", func() bool {
		return solo.Recorder.CallsN() == 1 && solo.LastReceipt() == ""
	})
	looksBeforeRestart := solo.LampLooks(lamp.AggregateID.String())

	// the due timer fired exactly once: FinishJob appended its event
	// regardless of the reaction failing afterward.
	entries, err := cli1.QueryLog(ctx, loom.LogQuery{Type: "JobFinished", AggregateID: job.AggregateID.String()})
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("JobFinished appended %d times before the restart, want 1", len(entries))
	}

	// stop client 1 — no Client.Close exists; canceling its context is
	// how every background runner's poll loop exits (confirmed in
	// startTimerRunner, timers.go) — then let the scripted failure
	// clear before client 2 picks the retry back up.
	cancel1()
	time.Sleep(100 * time.Millisecond)
	solo.SetFailReactAfterRecord(0)

	// client 2: same file, fresh client, same registry — Migrate is
	// idempotent (CREATE TABLE/INDEX IF NOT EXISTS), so re-running it
	// on the restart is safe.
	cli2, err := loom.New(loom.Config{SQLitePath: path, Registry: solo.NewRegistry()})
	if err != nil {
		t.Fatal(err)
	}
	if err := cli2.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := cli2.Start(ctx, 20*time.Millisecond); err != nil {
		t.Fatal(err)
	}

	waitFor(t, ctx, "the restarted service to finish the retried reaction", func() bool {
		return solo.LastReceipt() == "rec_"+job.AggregateID.String()
	})
	if n := solo.Recorder.CallsN(); n != 1 {
		t.Errorf("the journaled effect ran %d times across the restart, want 1", n)
	}

	entries, err = cli2.QueryLog(ctx, loom.LogQuery{Type: "JobFinished", AggregateID: job.AggregateID.String()})
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("JobFinished appended %d times after the restart, want 1", len(entries))
	}

	// the loop carries on: the restarted service keeps looking at the
	// still-lit lamp.
	waitFor(t, ctx, "the loop to keep looking at the lamp after the restart", func() bool {
		return solo.LampLooks(lamp.AggregateID.String()) > looksBeforeRestart
	})
}
