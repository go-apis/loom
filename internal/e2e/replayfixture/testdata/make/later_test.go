package loom_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e/replayfixture"
	"github.com/go-apis/loom/loomtest"
)

// TestMakeLaterStore is not part of this repository's tests: make.sh copies it into a release after v0.223.0 and runs it
// there. It leaves the SQLite store of the scenario. No test replays that, so its times are those of the run.
func TestMakeLaterStore(t *testing.T) {
	ctx := t.Context()
	o := replayfixture.NewOutside(time.Now())
	client := func() (*loom.Client, error) {
		cfg, err := o.Config()
		if err != nil {
			return nil, err
		}
		cfg.SQLitePath = os.Getenv("LOOM_FIXTURE_OUT")
		return loom.New(cfg)
	}
	c, err := client()
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	loomtest.TrustFreshResourceStore(t, c, replayfixture.Installation, "")
	closes := func(c *loom.Client) {
		end, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		if err := c.Close(end); err != nil {
			t.Error(err)
		}
	}
	last := c
	if err := replayfixture.Play(ctx, ctx, c, func() (*loom.Client, error) {
		closes(c)
		last, err = client()
		return last, err
	}); err != nil {
		t.Fatal(err)
	}
	closes(last)
}
