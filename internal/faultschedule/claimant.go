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

// Stepper is what drives a client that a caller polls.
type Stepper struct {
	Head      int64 // the log's head at the first open: where new processes start
	Processes func(context.Context) (int, error)
	Timers    func(context.Context, int) (int, error)
	Close     func() error
}

// StepperOpener is registered by loom at initialization, like
// ClaimantOpener. The last argument is nil for a store that is to be
// migrated, or the closed stepper whose place the new one takes.
type StepperOpener[Config, Client any] func(context.Context, Config, *Clock, *Stepper) (*Client, *Stepper, error)

var stepperOpener any

func RegisterStepperOpener[Config, Client any](open StepperOpener[Config, Client]) {
	stepperOpener = open
}

func OpenStepper[Config, Client any](ctx context.Context, cfg Config, clock *Clock, last *Stepper) (*Client, *Stepper, error) {
	return stepperOpener.(StepperOpener[Config, Client])(ctx, cfg, clock, last)
}
