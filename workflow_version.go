package loom

import (
	"context"
	"fmt"
	"slices"
)

// LookFunc is the look of a @loop aggregate at one version, or a migration
// between two.
type LookFunc = func(ctx context.Context) ([]Command, error)

// LoopMigrationDef is a registered move of a loop's instances between versions
// (`migrate @from(1) @to(2)`).
type LoopMigrationDef struct {
	From, To int
	Migrate  LookFunc
}

// ReactionDef is what a process does at a version that is not its current one
// (`react @v(1) { ... }`). Its fields are those of ReactorDef.
type ReactionDef struct {
	Version           int
	Events            []string
	Subs              []SubscriptionDef
	Effects           []string
	IdempotentEffects []string
	React             func(ctx context.Context, evt *Event) ([]Command, error)
}

// checkWorkflowVersions refuses a registry whose versions this release would
// not keep apart. It records no version of an instance or a delivery yet, so
// all of them are at version 1. To run a later version's code on them would be
// the silent change that versions are to prevent (ADR 0022). V03 to V05 of that
// record replace this check with pinned versions.
func checkWorkflowVersions(reg *Registry) error {
	for _, a := range reg.Aggregates {
		if a.Version > 1 {
			return fmt.Errorf("loom: aggregate %s begins at @v(%d), but this release does not keep the version of an instance yet: declare @v(1)", a.Name, a.Version)
		}
		for _, d := range a.Deadlines {
			if len(d.Versions) > 0 && !slices.Contains(d.Versions, 1) {
				return fmt.Errorf("loom: aggregate %s: deadline %s is not for version 1, but this release would start it for every instance", a.Name, d.Name)
			}
		}
	}
	for _, p := range reg.Processes {
		if p.Version > 1 {
			return fmt.Errorf("loom: process %s begins at @v(%d), but this release does not keep the version of a delivery yet: declare @v(1)", p.Name, p.Version)
		}
	}
	return nil
}
