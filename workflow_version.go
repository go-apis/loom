package loom

import (
	"context"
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

// newLoopVersion is the version at which a new instance of the loop begins: the
// current version of the schema, or nil if it declares none, which means 1
// as in rows from before versions. An insert into loom_loop_due passes it by
// newLoopVersionSQL.
func (c *Client) newLoopVersion(aggregate string) *int {
	if def := c.looping(aggregate); def != nil && def.Version > 0 {
		return &def.Version
	}
	return nil
}

// newLoopVersionSQL is the definition_version of a loop row that is created now. arg is
// the placeholder of newLoopVersion, and $1 to $4 name the instance. Every insert into
// loom_loop_due that can commit a new row has it, and no update of an existing row does.
//
// An instance that ended (LookDone) can have left a plan that it froze and never ran. It
// goes on at the version of that plan, which no look of another one advances. A loop that
// declares no version is not asked: its plans are at 1, as its rows.
func (c *Client) newLoopVersionSQL(aggregate, arg string) string {
	if c.newLoopVersion(aggregate) == nil {
		return arg
	}
	return `coalesce((SELECT max(` + planVersionSQL + `) FROM loom_operation_plans p LEFT JOIN ` + planRunSQL + `
		WHERE p.service=$1 AND p.aggregate_type=$2 AND p.namespace=$3 AND p.aggregate_id=$4 AND ` + planOpenSQL + `), ` + arg + `)`
}

// The version that a frozen plan p runs under, whose run is r if it has one: that of the look
// that froze it, until a migration of the instance has moved it. It is open until its run joins.
const (
	planVersionSQL = `coalesce(r.advanced_by, p.advanced_by, p.definition_version, 1)`
	planRunSQL     = `loom_operation_runs r ON r.service=p.service AND r.aggregate_type=p.aggregate_type
		AND r.namespace=p.namespace AND r.aggregate_id=p.aggregate_id AND r.operation_id=p.operation_id`
	planOpenSQL = `(r.operation_id IS NULL OR NOT r.joined)`
)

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
