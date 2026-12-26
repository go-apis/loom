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

func (r *Registry) declaresVersions() bool {
	return slices.ContainsFunc(r.Aggregates, func(a *AggregateDef) bool { return a.Version > 0 }) ||
		slices.ContainsFunc(r.Processes, func(p *ReactorDef) bool { return p.Version > 0 })
}

// newLoopVersion is the definition_version of a loop row that is created now:
// the current version of the schema, or nil if it declares none, which means 1
// as in rows from before versions. Every insert into loom_loop_due that can
// commit a new row passes it, and no update of an existing row does.
func (c *Client) newLoopVersion(aggregate string) *int {
	if def := c.looping(aggregate); def != nil && def.Version > 0 {
		return &def.Version
	}
	return nil
}

// checkWorkflowVersions refuses a registry whose versions this release would
// not keep apart. The version of an instance is recorded, but every instance
// is still looked at with the one current look, whatever its version, and that
// of a delivery is not recorded. To run a later version's code on work from
// before would be the silent change that versions are to prevent (ADR 0022).
// V04 and V05 of that record choose the handler, and replace this check.
func checkWorkflowVersions(reg *Registry) error {
	for _, a := range reg.Aggregates {
		if a.Version > 1 {
			return fmt.Errorf("loom: aggregate %s begins at @v(%d), but this release does not choose the look by an instance's version yet: declare @v(1)", a.Name, a.Version)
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
