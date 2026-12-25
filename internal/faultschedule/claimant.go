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

// ControllerOpener is registered by loom at initialization, like
// ClaimantOpener. The client it opens takes all the time its runners act on
// from the clock, on either store. Nothing outside this module can reach it.
type ControllerOpener[Config, Client any] func(Config, *Clock) (*Client, error)

var controllerOpener any

func RegisterControllerOpener[Config, Client any](open ControllerOpener[Config, Client]) {
	controllerOpener = open
}

func OpenController[Config, Client any](cfg Config, clock *Clock) (*Client, error) {
	return controllerOpener.(ControllerOpener[Config, Client])(cfg, clock)
}
