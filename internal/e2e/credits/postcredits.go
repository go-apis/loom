package credits

import (
	"context"

	"github.com/go-apis/loom"

	"github.com/go-apis/loom/internal/e2e/credits/loomgen"
)

// PostCredits implements loomgen.PostCreditsReactions. Yours to edit.
type PostCredits struct{}

// guide:begin policy
// post is every reaction of the policy. The commands join the transaction of the event.
func post(evt *loom.Event) (loom.Commands, error) {
	cmd, err := movement(evt.Namespace, evt.AggregateID, evt.Version, evt.At, evt.Data)
	if err != nil || cmd == nil {
		return nil, err
	}
	return loom.Issue(cmd)
}

// guide:end policy

func (h *PostCredits) OnCreditsClawedBack(ctx context.Context, evt *loom.Event, data *loomgen.CreditsClawedBack) (loom.Commands, error) {
	return post(evt)
}

func (h *PostCredits) OnCreditsCorrected(ctx context.Context, evt *loom.Event, data *loomgen.CreditsCorrected) (loom.Commands, error) {
	return post(evt)
}

func (h *PostCredits) OnCreditsGranted(ctx context.Context, evt *loom.Event, data *loomgen.CreditsGranted) (loom.Commands, error) {
	return post(evt)
}

func (h *PostCredits) OnCreditsSpent(ctx context.Context, evt *loom.Event, data *loomgen.CreditsSpent) (loom.Commands, error) {
	return post(evt)
}
