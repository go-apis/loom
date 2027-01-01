package loom_test

import (
	"context"
	"os"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e/replayfixture"
	"github.com/go-apis/loom/loomtest"
)

// TestMakeReplayFixture is not part of this repository's tests: make.sh copies
// it into v0.223.0 and runs it there. Everything runs in a synctest bubble, so
// that every time in the store, also the default of a column, is read from its
// simulated clock.
func TestMakeReplayFixture(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		time.Sleep(time.Until(time.Date(2026, 3, 2, 9, 0, 0, 0, time.UTC)))
		ctx := t.Context()
		running, stop := context.WithCancel(ctx)
		defer stop()
		o := replayfixture.NewOutside(time.Now())
		cfg, err := o.Config()
		if err != nil {
			t.Fatal(err)
		}
		cfg.SQLitePath = os.Getenv("LOOM_FIXTURE_OUT")
		c, err := loom.New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := c.Migrate(ctx); err != nil {
			t.Fatal(err)
		}
		loomtest.TrustFreshResourceStore(t, c, replayfixture.Installation, "")
		if err := replayfixture.Play(ctx, running, c, func() (*loom.Client, error) {
			stop()
			synctest.Wait()
			return c, nil
		}); err != nil {
			t.Error(err)
		}
		t.Logf("done at %s", time.Now().UTC().Format(time.RFC3339Nano))
		if err := loom.CloseSQLite(c); err != nil {
			t.Error(err)
		}
	})
}
