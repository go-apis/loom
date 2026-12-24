package faultschedule

import "context"

// ClaimantOpener is registered by loom at initialization. The type parameters
// let loomtest use Loom's concrete types without a reverse import from here.
type ClaimantOpener[Config, Client any] func(Config, *Clock) (*Client, func(context.Context, int) (int, error), func() error, error)

var claimantOpener any

func RegisterClaimantOpener[Config, Client any](open ClaimantOpener[Config, Client]) {
	claimantOpener = open
}

func OpenClaimant[Config, Client any](cfg Config, clock *Clock) (*Client, func(context.Context, int) (int, error), func() error, error) {
	return claimantOpener.(ClaimantOpener[Config, Client])(cfg, clock)
}
