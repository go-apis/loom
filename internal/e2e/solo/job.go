package solo

import (
	"context"

	"github.com/go-apis/loom"

	"github.com/go-apis/loom/internal/e2e/solo/loomgen"
)

// Job implements loomgen.JobHandlers. Yours to edit — loom generate never
// rewrites this file.
type Job struct{}

func (h *Job) FinishJob(ctx context.Context, state *loomgen.Job, cmd *loomgen.FinishJob) ([]loom.DomainEvent, error) {
	if state.Status == "finished" {
		return nil, nil
	}
	return []loom.DomainEvent{&loomgen.JobFinished{Status: "finished"}}, nil
}

func (h *Job) StartJob(ctx context.Context, state *loomgen.Job, cmd *loomgen.StartJob) ([]loom.DomainEvent, error) {
	if state.Status == "started" {
		return nil, nil
	}
	return []loom.DomainEvent{&loomgen.JobStarted{Status: "started"}}, nil
}
