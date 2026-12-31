package e2e_test

import (
	"testing"
	"time"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/e2e/replayfixture"
	"github.com/go-apis/loom/loomtest"
)

// TestBatchRunsOnce: a batch completes, and each of its commands ran once.
func TestBatchRunsOnce(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		c := replayClient(t, store, replayfixture.NewOutside(time.Now()))
		if err := c.Migrate(t.Context()); err != nil {
			t.Fatal(err)
		}
		loomtest.TrustFreshResourceStore(t, c, replayfixture.Installation, "")
		in := replayfixture.Bystander // its look does nothing
		cmd := func() loom.Command {
			return &replayfixture.Note{CommandBase: loom.CommandBase{Namespace: in.Namespace, AggregateID: in.ID}, Noted: replayfixture.Noted{Kind: "batched"}}
		}
		id, err := c.EnqueueBatch(t.Context(), in.Namespace, []loom.Command{cmd(), cmd()})
		if err != nil {
			t.Fatal(err)
		}
		if err := c.Start(t.Context(), 10*time.Millisecond); err != nil {
			t.Fatal(err)
		}
		waitFor(t, t.Context(), "the batch to complete", func() bool {
			b, err := c.GetBatch(t.Context(), id)
			return err == nil && b.Status == "completed" && b.Done == 2 && b.Failed == 0
		})
		state, _, err := c.Load(t.Context(), in.Aggregate, in.Namespace, in.ID)
		if err != nil {
			t.Fatal(err)
		}
		if n := len(state.(*replayfixture.State).Kinds); n != 2 {
			t.Errorf("2 commands ran %d times", n)
		}
	})
}
