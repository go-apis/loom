package solo

import (
	"context"
	"time"

	"github.com/go-apis/loom"

	"github.com/go-apis/loom/internal/e2e/solo/loomgen"
)

// FinishAfter is how long after it starts a job's FinishJob timer fires.
// Variable so tests can shrink it.
var FinishAfter = 5 * time.Second

// ScheduleFinish implements loomgen.ScheduleFinishReactions. Yours to edit.
type ScheduleFinish struct{}

func (h *ScheduleFinish) OnJobStarted(ctx context.Context, evt *loom.Event, data *loomgen.JobStarted) ([]loom.Command, error) {
	return []loom.Command{
		loom.After(&loomgen.FinishJob{
			CommandBase: loom.CommandBase{AggregateID: evt.AggregateID, Namespace: evt.Namespace},
		}, FinishAfter),
	}, nil
}
