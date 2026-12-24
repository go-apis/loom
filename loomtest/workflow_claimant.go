package loomtest

import (
	"context"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/faultschedule"
)

// WorkflowClaimant drives real, durable workflow looks without starting the
// client's background runners. Use Client for migration, dispatch, delivery,
// and inspection. Use disposable storage and local substitutes for providers.
type WorkflowClaimant struct {
	Client   *loom.Client
	schedule *FaultSchedule
	config   loom.Config
	poll     func(context.Context, int) (int, error)
	close    func() error
}

// OpenWorkflowClaimant opens a client whose workflow clock follows the
// schedule. Call Client.Migrate once during setup. Open a second claimant on
// the same SQLite file or PostgreSQL database and service to exercise competition.
// For PostgreSQL, Config.DB supplies the configuration for an independent
// pool that the claimant owns. Run session setup through the pool's hooks.
// Each claimant may have its own registry handlers. Do not call Client.Start.
func (s *FaultSchedule) OpenWorkflowClaimant(cfg loom.Config) (*WorkflowClaimant, error) {
	c, poll, closeStore, err := faultschedule.OpenClaimant[loom.Config, loom.Client](cfg, s.schedule.Clock())
	if err != nil {
		return nil, err
	}
	return &WorkflowClaimant{Client: c, schedule: s, config: cfg, poll: poll, close: closeStore}, nil
}

// Poll claims and processes up to limit due looks using the real workflow
// runner. It returns the number claimed. Inspect Client.LoopDue and committed
// state to check callback failures and settlements. For a paused claimant,
// run Poll in a goroutine and signal entry and release from the callback.
func (w *WorkflowClaimant) Poll(ctx context.Context, limit int) (int, error) {
	return w.poll(ctx, limit)
}

// Close retires the claimant and closes its SQLite handles or PostgreSQL pool.
// Join any active Poll before calling Close.
func (w *WorkflowClaimant) Close() error { return w.close() }

// Restart closes the claimant and opens a fresh client and connections on the
// same store, with the same configuration and schedule. Join any active Poll first.
func (w *WorkflowClaimant) Restart() (*WorkflowClaimant, error) {
	if err := w.Close(); err != nil {
		return nil, err
	}
	return w.schedule.OpenWorkflowClaimant(w.config)
}
