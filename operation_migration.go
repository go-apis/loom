package loom

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"
	"unicode/utf8"
)

// The policy of an open operation can be moved to another revision (ADR 0022).
// The frozen plan never changes: the policy in use is that of the plan, or
// else the one in the last row of loom_operation_migrations, and
// loom_operation_runs.policy_revision says which.

// ErrOperationMigrationRefused is wrapped by every refusal of
// Client.MigrateOperation. Nothing has changed.
var ErrOperationMigrationRefused = errors.New("loom: operation migration refused")

// UnreadPolicyRevision is the OperationHold.Code of an operation that a
// migration moved to a policy revision that the build does not read
// (OperationAdvance.PolicyRevisions).
const UnreadPolicyRevision = "policy_revision"

// OperationMigration registers a move of an operation's policy between two
// revisions (Config.OperationMigrations). It runs only when somebody calls
// Client.MigrateOperation. The way back to the revision that the plan was
// frozen with needs none.
type OperationMigration struct {
	Aggregate string // the @loop aggregate whose operations it is for
	From, To  string
	// Migrate gets the frozen plan and the policy in use, and returns the new
	// policy as non-null JSON. Both are copies, so it may work in place. It only
	// computes: it runs for a dry run too. It cannot change the children, their
	// order, deadlines, requirements or budgets. That is a new operation.
	Migrate func(plan OperationPlan, policy OperationPolicy) (json.RawMessage, error)
}

// OperationMigrationRequest asks for one move of an operation's policy.
type OperationMigrationRequest struct {
	// From is the revision in use and To the one to use from now on.
	From, To string
	Reason   string
	// ExpectedVersion is the run's version that was reviewed
	// (Client.OperationRunControl).
	ExpectedVersion int64
	// DryRun makes the same checks and answers the new policy, and writes
	// nothing.
	DryRun bool
	// Supports is what the looks of this build pass as
	// OperationAdvance.Supports. A dry run asks it about every unfinished child
	// under the new policy. It is not used otherwise.
	Supports func(policy OperationPolicy, child OperationChild) error
}

// OperationMigrationRecord is what is kept of a migration. Later ones do not
// change it.
type OperationMigrationRecord struct {
	From string `json:"from"`
	To   string `json:"to"`
	// FromDigest and ToDigest are of the two policies, as "sha256:<hex>" of
	// their stored bytes. Policy is the new one.
	FromDigest string          `json:"from_digest"`
	ToDigest   string          `json:"to_digest"`
	Policy     json.RawMessage `json:"policy"`
	Actor      string          `json:"actor"`
	Reason     string          `json:"reason"`
	// Version is the run's version after the migration, and Release that of the
	// build that ran it (Config.Release).
	Version int64     `json:"version"`
	Release int64     `json:"release,omitempty"`
	At      time.Time `json:"at"`
}

// OperationMigrationResult is the answer of Client.MigrateOperation. In a dry
// run the record was not written, and its Version is zero.
type OperationMigrationResult struct {
	OperationMigrationRecord
	// Unsupported is the unfinished children that Supports refuses under the
	// new policy, in plan order. Only a dry run with a Supports asks.
	Unsupported []UnsupportedOperationPolicy `json:"unsupported,omitempty"`
}

// UnsupportedOperationPolicy is a child that a build cannot run under a policy.
type UnsupportedOperationPolicy struct {
	Child  string `json:"child"`
	Reason string `json:"reason"`
}

// checkOperationMigrations refuses a registration that could never run, or
// that leaves open which function does.
func checkOperationMigrations(reg *Registry, migrations []OperationMigration) error {
	seen := make(map[[3]string]bool, len(migrations))
	for _, m := range migrations {
		name := fmt.Sprintf("loom: Config.OperationMigrations: %s from %q to %q", m.Aggregate, m.From, m.To)
		if !slices.ContainsFunc(reg.Aggregates, func(a *AggregateDef) bool { return a.Name == m.Aggregate }) {
			return fmt.Errorf("%s: the schema has no such aggregate", name)
		}
		if !operationPlanKey(m.From) || !operationPlanKey(m.To) || m.From == m.To || m.Migrate == nil {
			return fmt.Errorf("%s: needs two different revisions and a function", name)
		}
		key := [3]string{m.Aggregate, m.From, m.To}
		if seen[key] {
			return fmt.Errorf("%s: registered twice", name)
		}
		seen[key] = true
	}
	return nil
}

// MigrateOperation moves the policy of an open operation to another revision,
// with a record. The actor is ctx's Metadata.Actor (WithMeta). To is a revision
// that a registered OperationMigration leads to, or the one that the plan was
// frozen with.
//
// The record, the run's new policy revision, a history revision and a wake of
// the parent commit together. The frozen plan stays as it is, and so does every
// child: a running attempt goes on under the revision it began with, and later
// starts use the new one. A look in progress decides again.
//
// The first move to another revision also writes a release floor, in the same
// transaction and whether or not the service declares a version: a Loom from
// before policy migrations that states its release then refuses to start, where
// it would run later children under the frozen policy. A build that states no
// release (Config.Release) writes none. The way back does not lift it. An operator
// can (docs/notes/workflow-recovery.md).
//
// It is refused, with ErrOperationMigrationRefused, without an actor or a
// reason, for a run at another version (also ErrOperationVersionConflict), for
// another revision in use than From, for a run that is closing or has joined,
// and without a registered function. The way back to the frozen revision is
// refused too while an attempt that began under another one can still finish.
// The caller authenticates the actor and authorizes the parent in its namespace.
func (c *Client) MigrateOperation(ctx context.Context, parent ChildRef, operationID string, req OperationMigrationRequest) (OperationMigrationResult, error) {
	ctx, leave, err := c.enter(ctx, "migrate operation")
	if err != nil {
		return OperationMigrationResult{}, err
	}
	defer leave()
	var none OperationMigrationResult
	actor := MetaFrom(ctx).Actor
	if !operationPlanKey(actor) {
		return none, refuseMigration("it needs an actor (loom.WithMeta)")
	}
	if !operationPlanKey(req.Reason) {
		return none, refuseMigration("it needs a reason")
	}
	if !operationPlanKey(operationID) || !operationPlanKey(req.From) || !operationPlanKey(req.To) || req.From == req.To || req.ExpectedVersion < 1 {
		return none, refuseMigration("it needs an operation ID, two different policy revisions and the run's version")
	}

	// The product's function runs outside the transaction. The run's version
	// says below that what it was given still stands.
	plan, found, err := c.OperationPlan(ctx, parent.Aggregate, parent.Namespace, parent.ID, operationID)
	if err != nil {
		return none, err
	}
	if !found {
		return none, fmt.Errorf("%w: %w: %q", ErrOperationMigrationRefused, ErrOperationNotFrozen, operationID)
	}
	run, at, err := c.migratableRun(ctx, c.db, parent, plan, req)
	if err != nil {
		return none, err
	}
	policy, err := c.operationPolicy(ctx, parent, plan, run.PolicyRevision)
	if err != nil {
		return none, err
	}
	next := OperationMigrationRecord{From: req.From, To: req.To, FromDigest: operationPolicyDigest(policy.Policy),
		Actor: actor, Reason: req.Reason, Release: c.release, At: at}
	if next.Policy, err = c.migratedPolicy(ctx, parent, plan, policy, req.To); err != nil {
		return none, err
	}
	next.ToDigest = operationPolicyDigest(next.Policy)

	if req.DryRun {
		out := OperationMigrationResult{OperationMigrationRecord: next}
		if req.Supports != nil {
			err = OperationAdvance{Supports: req.Supports}.eachUnsupported(plan, OperationPolicy{Revision: req.To, Policy: next.Policy}, run.OperationRun,
				func(u *unsupportedChildError) {
					out.Unsupported = append(out.Unsupported, UnsupportedOperationPolicy{Child: u.child, Reason: u.reason})
				})
		}
		if err != nil {
			return none, err
		}
		return out, nil
	}

	tx, err := c.db.Begin(ctx)
	if err != nil {
		return none, err
	}
	defer tx.Rollback(ctx)
	if run, next.At, err = c.migratableRun(ctx, tx, parent, plan, req); err != nil {
		return none, err
	}
	run.PolicyRevision = ""
	if req.To != plan.PolicyRevision {
		run.PolicyRevision = req.To
	}
	next.Version = req.ExpectedVersion + 1
	change := run.delta()
	change.Policy = &operationPolicyChange{From: req.From, To: req.To}
	raw, err := json.Marshal(run)
	if err != nil {
		return none, err
	}
	history, err := json.Marshal(change)
	if err != nil {
		return none, err
	}
	if err := c.updateOperationRun(ctx, tx, parent, operationRunDraft{id: operationID, revision: req.ExpectedVersion, raw: raw, history: history}); err != nil {
		return none, err
	}
	args := []any{c.reg.Service, parent.Aggregate, parent.Namespace, parent.ID, operationID}
	if _, err := tx.Exec(ctx, `UPDATE loom_operation_runs SET policy_revision=NULLIF($6,'')
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND operation_id=$5`,
		append(args, run.PolicyRevision)...); err != nil {
		return none, err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO loom_operation_migrations
		(service, aggregate_type, namespace, aggregate_id, operation_id, revision, from_revision, to_revision, from_digest, to_digest, policy, actor, reason, release, at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)`,
		append(args, next.Version, next.From, next.To, next.FromDigest, next.ToDigest, []byte(next.Policy), next.Actor, next.Reason, next.Release, next.At)...); err != nil {
		return none, err
	}
	if err := c.wakeLoop(ctx, tx, parent.Aggregate, parent.Namespace, parent.ID); err != nil {
		return none, err
	}
	if run.PolicyRevision != "" {
		if err := c.keepPolicyFloor(ctx, tx); err != nil {
			return none, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return none, err
	}
	return OperationMigrationResult{OperationMigrationRecord: next}, nil
}

func refuseMigration(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrOperationMigrationRefused, fmt.Sprintf(format, args...))
}

// migratableRun reads the run that a request is about, and the store's time.
// With a transaction it locks the parent first, as every writer of a run does.
func (c *Client) migratableRun(ctx context.Context, q querier, parent ChildRef, plan OperationPlan, req OperationMigrationRequest) (OperationControlledRun, time.Time, error) {
	var none OperationControlledRun
	active, err := c.lockOperationParent(ctx, q, parent)
	if err != nil {
		return none, time.Time{}, err
	}
	run, revision, _, err := c.readOperationRun(ctx, q, parent, plan.ID)
	if err != nil {
		return none, time.Time{}, err
	}
	at, err := c.agentClock(ctx, q)
	if err != nil {
		return none, time.Time{}, err
	}
	switch inUse := run.policyInUse(plan); {
	case revision == 0:
		return none, at, refuseMigration("operation %q has no run", plan.ID)
	case revision != req.ExpectedVersion:
		return none, at, fmt.Errorf("%w: %w", ErrOperationMigrationRefused, ErrOperationVersionConflict)
	case run.Joined, !active:
		return none, at, refuseMigration("operation %q has ended", plan.ID)
	case run.Close != nil:
		return none, at, refuseMigration("operation %q is closing", plan.ID)
	case inUse != req.From:
		return none, at, refuseMigration("operation %q uses policy revision %q, not %q", plan.ID, inUse, req.From)
	}
	if req.To == plan.PolicyRevision {
		for _, child := range run.Children {
			// A finish is accepted before the deadline at microseconds.
			if child.Status == OperationRunning && child.PolicyRevision != "" && at.Before(child.Deadline.Truncate(time.Microsecond)) {
				return none, at, refuseMigration("attempt %d of child %q began under policy revision %q and can still finish: wait for it, or cancel the child", child.Attempt, child.ID, child.PolicyRevision)
			}
		}
	}
	return run, at, nil
}

// migratedPolicy is the policy at the revision to.
func (c *Client) migratedPolicy(ctx context.Context, parent ChildRef, plan OperationPlan, policy OperationPolicy, to string) (json.RawMessage, error) {
	if to == plan.PolicyRevision {
		return plan.Policy, nil
	}
	i := slices.IndexFunc(c.operationMigrations, func(m OperationMigration) bool {
		return m.Aggregate == parent.Aggregate && m.From == policy.Revision && m.To == to
	})
	if i < 0 {
		return nil, refuseMigration("this build has no migration of %s from policy revision %q to %q", parent.Aggregate, policy.Revision, to)
	}
	// The function gets a plan and a policy of its own, which it may write to.
	own, _, err := c.OperationPlan(ctx, parent.Aggregate, parent.Namespace, parent.ID, plan.ID)
	if err != nil {
		return nil, err
	}
	next, err := c.operationMigrations[i].Migrate(own, policy.own())
	if err != nil {
		return nil, fmt.Errorf("%w: from policy revision %q to %q: %w", ErrOperationMigrationRefused, policy.Revision, to, err)
	}
	if !validOperationPolicy(next) {
		return nil, refuseMigration("the policy at revision %q is not non-null JSON", to)
	}
	return json.Marshal(next) // normalized, as that of a plan is
}

// OperationMigrations reads the records of an operation's migrations in
// ascending run version, also after join. Start after version zero and go on
// after the last Version. Limit is from 1 to 1000. The caller authorizes
// access to the parent in its namespace.
func (c *Client) OperationMigrations(ctx context.Context, parent ChildRef, operationID string, afterVersion int64, limit int) ([]OperationMigrationRecord, error) {
	if !operationPlanKey(operationID) || afterVersion < 0 || limit < 1 || limit > 1000 {
		return nil, errors.New("loom: reading operation migrations needs an operation ID, nonnegative version and a limit from 1 to 1000")
	}
	rows, err := c.db.Query(ctx, `
		SELECT revision, from_revision, to_revision, from_digest, to_digest, policy, actor, reason, release, at FROM loom_operation_migrations
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND operation_id=$5 AND revision>$6
		ORDER BY revision LIMIT $7`,
		c.reg.Service, parent.Aggregate, parent.Namespace, parent.ID, operationID, afterVersion, limit)
	if err != nil {
		return nil, err
	}
	return collectRows(rows, func(row ScanRow) (r OperationMigrationRecord, err error) {
		var policy []byte
		err = row.Scan(&r.Version, &r.From, &r.To, &r.FromDigest, &r.ToDigest, &policy, &r.Actor, &r.Reason, &r.Release, &r.At)
		r.Policy, r.At = policy, r.At.UTC()
		return r, err
	})
}

// LoadOperationPolicy reads the policy that an operation of the current look's
// instance runs under: that of its frozen plan, or the one that the last
// migration gave it. Build commands from it, and not from OperationPlan.Policy.
// The plan may be staged by the same look. It returns false without a plan.
//
// If a migration commits between this read and the look's AdvanceOperation, the
// look is dropped and made again.
func LoadOperationPolicy(ctx context.Context, operationID string) (OperationPolicy, bool, error) {
	c, ok := ctx.Value(readerKey{}).(*Client)
	said, looking := ctx.Value(lookSaidKey{}).(*lookSaid)
	if !ok || !looking {
		return OperationPolicy{}, false, errors.New("loom: LoadOperationPolicy needs a runtime look context")
	}
	plan, _, found, err := said.operationPlan(ctx, operationID)
	if err != nil || !found {
		return OperationPolicy{}, false, err
	}
	l := LookingAt(ctx)
	parent := ChildRef{l.Aggregate, l.Namespace, l.ID}
	run, _, _, err := c.readOperationRun(ctx, c.db, parent, operationID)
	if err != nil {
		return OperationPolicy{}, false, err
	}
	policy, err := c.operationPolicy(ctx, parent, plan, run.PolicyRevision)
	if err == nil {
		err = said.samePolicy(operationID, policy)
	}
	if err != nil {
		return OperationPolicy{}, false, err
	}
	if said.policies == nil {
		said.policies = make(map[string][2]string)
	}
	said.policies[operationID] = [2]string{policy.Revision, operationPolicyDigest(policy.Policy)}
	return policy, true, nil
}

// samePolicy fails a look that was told another policy of the operation
// before, since it would decide by two.
func (s *lookSaid) samePolicy(operationID string, policy OperationPolicy) error {
	if prior, ok := s.policies[operationID]; ok && prior != [2]string{policy.Revision, operationPolicyDigest(policy.Policy)} {
		return errOperationRunChanged
	}
	return nil
}

// operationPlan is the plan staged by this look, or else the committed one, with the version
// that it is at. A staged one is taken for the look's own: writeOperationPlan finds out if it
// was frozen before.
func (s *lookSaid) operationPlan(ctx context.Context, operationID string) (plan OperationPlan, at int, found bool, err error) {
	if s.plan != nil && s.plan.id == operationID {
		err = json.Unmarshal(s.plan.raw, &plan)
		return plan, versionOf(s.version), err == nil, err
	}
	c, ok := ctx.Value(readerKey{}).(*Client)
	if !ok {
		return plan, 0, false, errors.New("loom: reading an operation plan needs a runtime look context")
	}
	l := LookingAt(ctx)
	return c.operationPlanAt(ctx, l.Aggregate, l.Namespace, l.ID, operationID)
}

// policyInUse is the revision of the policy that the run is at.
func (r *OperationControlledRun) policyInUse(plan OperationPlan) string {
	if r.PolicyRevision == "" {
		return plan.PolicyRevision
	}
	return r.PolicyRevision
}

// operationPolicy is the policy of a run whose stored policy revision is
// migrated. Without one it is that of the plan, and needs no read.
func (c *Client) operationPolicy(ctx context.Context, parent ChildRef, plan OperationPlan, migrated string) (OperationPolicy, error) {
	if migrated == "" {
		return OperationPolicy{Revision: plan.PolicyRevision, Policy: plan.Policy}, nil
	}
	var raw []byte
	err := c.db.QueryRow(ctx, `SELECT policy FROM loom_operation_migrations
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND operation_id=$5 AND to_revision=$6
		ORDER BY revision DESC LIMIT 1`,
		c.reg.Service, parent.Aggregate, parent.Namespace, parent.ID, plan.ID, migrated).Scan(&raw)
	if err != nil {
		return OperationPolicy{}, fmt.Errorf("loom: policy revision %q of operation %q: %w", migrated, plan.ID, err)
	}
	return OperationPolicy{Revision: migrated, Policy: raw}, nil
}

func operationPolicyDigest(policy json.RawMessage) string {
	return fmt.Sprintf("sha256:%x", sha256.Sum256(policy))
}

func validOperationPolicy(policy json.RawMessage) bool {
	return utf8.Valid(policy) && json.Valid(policy) && !bytes.Equal(bytes.TrimSpace(policy), []byte("null"))
}

// unreadPolicy is the hold of a run at a policy revision that a migration
// introduced and this build does not list, or nil.
func (o OperationAdvance) unreadPolicy(plan OperationPlan, run OperationControlledRun) *OperationHold {
	if run.PolicyRevision == "" || run.Joined || slices.Contains(o.PolicyRevisions, run.PolicyRevision) {
		return nil
	}
	return &OperationHold{
		Code:   UnreadPolicyRevision,
		Reason: fmt.Sprintf("this build does not read policy revision %q, which a migration introduced", run.PolicyRevision),
		Remedy: fmt.Sprintf("deploy a build that reads it, or migrate the policy back to revision %q", plan.PolicyRevision),
	}
}
