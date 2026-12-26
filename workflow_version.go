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

// currentVersion is the version at which the loop's new instances begin.
func (a *AggregateDef) currentVersion() int { return max(a.Version, 1) }

// ForVersion is the loop as an instance at that version has it: the version's
// look, and the deadlines, agents and resources that belong to it (@in). It is
// nil if this build carries no look of the version.
func (a *AggregateDef) ForVersion(version int) *AggregateDef {
	look := a.Look
	if version != a.currentVersion() {
		look = a.Looks[version]
	}
	if look == nil {
		return nil
	}
	if a.Version == 0 {
		return a
	}
	def := *a
	def.Look = look
	def.Deadlines = inVersion(a.Deadlines, version, func(d DeadlineDef) []int { return d.Versions })
	def.Agents = inVersion(a.Agents, version, func(d AgentDef) []int { return d.Versions })
	def.Resources = inVersion(a.Resources, version, func(d ResourceDef) []int { return d.Versions })
	return &def
}

func inVersion[T any](defs []T, version int, in func(T) []int) []T {
	return slices.DeleteFunc(slices.Clone(defs), func(d T) bool {
		versions := in(d)
		return len(versions) > 0 && !slices.Contains(versions, version)
	})
}

// versionOf reads a recorded version: none is 1.
func versionOf(stored *int) int {
	if stored == nil {
		return 1
	}
	return *stored
}

// checkWorkflowVersions refuses a process that begins above version 1. The
// version of a delivery is not recorded yet, and to run a later version's code
// on one from before would be the silent change that versions are to prevent
// (ADR 0022). V05 of that record chooses the reaction, and replaces this check.
func checkWorkflowVersions(reg *Registry) error {
	for _, p := range reg.Processes {
		if p.Version > 1 {
			return fmt.Errorf("loom: process %s begins at @v(%d), but this release does not keep the version of a delivery yet: declare @v(1)", p.Name, p.Version)
		}
	}
	return nil
}
