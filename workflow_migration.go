package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime/debug"
	"slices"
	"strings"
	"time"

	"github.com/go-apis/loom/internal/panics"
	"github.com/google/uuid"
)

// The migration of one instance of a @loop to another version (ADR 0022).
//
// It runs as a look under the instance's lease, but it is no look at the
// input: events, messages, notes and expired waits stay for the first look at
// the new version. One transaction has its commands, the waits it changed, the
// releases of resources, the new version, the end of a hold and the record.
// Nobody else can look meanwhile. What anybody else changes is found under the
// row's lock, and refuses the migration.

// ErrWorkflowMigrationRefused is wrapped by every refusal of
// Client.MigrateWorkflow and Client.RedriveDeadLetterAs. Nothing has changed
// but the record of the refusal.
var ErrWorkflowMigrationRefused = errors.New("loom: workflow migration refused")

// ErrWorkflowChanged is wrapped too if the instance is no longer as it was
// inspected (Client.InspectWorkflow). Review it again.
var ErrWorkflowChanged = errors.New("the instance has changed since it was inspected")

// WorkflowMigrationRequest asks for the migration of one instance.
type WorkflowMigrationRequest struct {
	// To is the target version. The build has to carry it, and a `migrate`
	// from the instance's version to it. It need not carry the latter.
	To     int
	Reason string
	// Token is that of the inspection that was reviewed (InspectWorkflow). Only
	// a dry run can do without: it answers the one of what it saw.
	Token string
	// DryRun runs the migration and rolls it back. No refusal is recorded.
	DryRun bool
}

// WorkflowMigrationResult is the record of a migration. In a dry run it was not
// written.
type WorkflowMigrationResult struct {
	WorkflowRecord
	DryRun bool `json:"dry_run,omitempty"`
	// Token stands for the instance as the migration found it.
	Token string `json:"token,omitempty"`
	// Commands are what the migration returned, by type.
	Commands []string `json:"commands,omitempty"`
}

// WorkflowMigrating is what a migration function is told, beside LookingAt.
type WorkflowMigrating struct {
	From, To int
	// Open is what it has to name (KeepOpen).
	Open WorkflowOpen
}

// Keeping names open work that a migration leaves as it is.
type Keeping struct {
	Waits, Approvals, Agents, Resources, Operations []string
}

// workflowMigrating is what a migration function says beside what a look can.
type workflowMigrating struct {
	WorkflowMigrating
	keep Keeping
}

// Migrating is what the running migration is about. Each call answers a copy of
// its own, so to change it changes no record. ok is false in a look.
func Migrating(ctx context.Context) (m WorkflowMigrating, ok bool) {
	s, _ := ctx.Value(lookSaidKey{}).(*lookSaid)
	if s == nil || s.migrating == nil {
		return m, false
	}
	m = s.migrating.WorkflowMigrating
	m.Open = m.Open.own()
	return m, true
}

// KeepOpen names open work that a migration keeps. A migration must name
// everything that is open: the waits it keeps here, and those it ends with
// StopWaiting or replaces with WaitFor; each approval, agent request and
// operation here, since it cannot end them; each resource here if the new
// version declares it, or else with Release. One that is left out is a refusal
// that names it. Naming what is not open does nothing, so a migration can name
// all that its versions use. Outside a migration it is an error.
func KeepOpen(ctx context.Context, keep Keeping) error {
	s, _ := ctx.Value(lookSaidKey{}).(*lookSaid)
	if s == nil || s.migrating == nil {
		return errors.New("loom: KeepOpen outside a migration of a workflow")
	}
	k := &s.migrating.keep
	k.Waits = append(k.Waits, keep.Waits...)
	k.Approvals = append(k.Approvals, keep.Approvals...)
	k.Agents = append(k.Agents, keep.Agents...)
	k.Resources = append(k.Resources, keep.Resources...)
	k.Operations = append(k.Operations, keep.Operations...)
	return nil
}

var errMigrationDryRun = errors.New("loom: dry run")

// MigrateWorkflow moves one instance of a @loop to another version with the
// registered migration, and records it. The actor is ctx's Metadata.Actor
// (WithMeta). The migration's commands, the waits it changed, the new version,
// the end of a hold and the record commit together, and the instance is looked
// at now. A failure count or a park from before ends, as after a look that
// succeeded.
//
// The function runs once for each call, also for a dry run, so it only reads
// and says. It can return commands and use WaitFor, StopWaiting, Release and
// KeepOpen. Whatever else a look can say is for the look that follows.
//
// Every refusal wraps ErrWorkflowMigrationRefused, and is recorded unless it is
// of a dry run: no actor or reason, no such migration, an instance that changed
// since the inspection (also ErrWorkflowChanged), one that is being looked at
// or is releasing its resources to end, open work that was not named, an error
// of the function or of a command, and a lost lease. An instance without a loop
// row answers ErrWorkflowInactive. The caller authenticates the actor and
// authorizes the instance in its namespace.
func (c *Client) MigrateWorkflow(ctx context.Context, ref ChildRef, req WorkflowMigrationRequest) (WorkflowMigrationResult, error) {
	var out WorkflowMigrationResult
	ctx, leave, err := c.enter(ctx, "migrate workflow")
	if err != nil {
		return out, err
	}
	defer leave()
	in := loopInstance{ref.Aggregate, ref.Namespace, ref.ID}
	s, found, err := c.readWorkflow(ctx, c.db, in)
	if err != nil {
		return out, err
	}
	if !found {
		return out, fmt.Errorf("loom: %s %s: %w", ref.Aggregate, ref.ID, ErrWorkflowInactive)
	}
	m := &workflowMigration{c: c, in: in, req: req, before: s, out: WorkflowMigrationResult{DryRun: req.DryRun, WorkflowRecord: WorkflowRecord{
		Action: workflowMigrate, Outcome: workflowDone, Instance: ref, From: s.Version, To: req.To, Actor: MetaFrom(ctx).Actor, Reason: req.Reason,
		Release: c.release, Generation: max(c.gen.n, 0)}}}
	err = m.run(ctx)
	if err == nil {
		if !req.DryRun {
			c.nudgeResources()
			c.log.InfoContext(ctx, "workflow migrated", "aggregate", in.aggregate, "namespace", in.namespace, "id", in.id,
				"from", m.out.From, "to", m.out.To, "actor", m.out.Actor)
		}
		return m.out, nil
	}
	if !req.DryRun && m.committed(ctx) {
		return m.out, nil // only the reply to the commit was lost
	}
	m.out.Before, m.out.After = &m.before.Open, nil
	err = c.refuseWorkflow(ctx, &m.out.WorkflowRecord, err, !req.DryRun)
	return m.out, err
}

// refuseWorkflow makes a record that of a refusal for cause, and writes it.
func (c *Client) refuseWorkflow(ctx context.Context, r *WorkflowRecord, cause error, write bool) error {
	r.Outcome, r.Error = workflowRefused, storableText(cause.Error())
	err := fmt.Errorf("%w: %w", ErrWorkflowMigrationRefused, cause)
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if r.At.IsZero() {
		r.At = c.workflowNow()
	}
	if !write {
		return err
	}
	stored := *r
	// The columns take any text but what is no text at all.
	stored.Actor, stored.Reason = storableText(r.Actor), storableText(r.Reason)
	if lost := c.writeWorkflowRecord(ctx, c.db, stored); lost != nil {
		return errors.Join(err, fmt.Errorf("loom: the refusal is not recorded: %w", lost))
	}
	return err
}

func storableText(s string) string {
	return strings.ReplaceAll(strings.ToValidUTF8(s, "\uFFFD"), "\x00", "")
}

type workflowMigration struct {
	c      *Client
	in     loopInstance
	req    WorkflowMigrationRequest
	before workflowSnapshot
	target *AggregateDef // the loop at the target version
	lease  dueLook
	sent   bool   // the transaction may have committed
	unit   string // the correlation ID of its events
	out    WorkflowMigrationResult
}

func (m *workflowMigration) run(ctx context.Context) error {
	migrate, err := m.registered()
	if err != nil {
		return err
	}
	switch {
	case !operationPlanKey(m.out.Actor):
		return errors.New("it needs an actor (loom.WithMeta)")
	case !operationPlanKey(m.req.Reason):
		return errors.New("it needs a reason")
	case m.req.Token == "" && !m.req.DryRun:
		return errors.New("it needs the token of the inspection that was reviewed")
	}
	entered := m.c.clock.Now()
	if err := m.claim(ctx); err != nil {
		return err
	}
	// After the commit this finds another lease, or none.
	defer m.c.releaseLooks([]dueLook{m.lease})
	work, cancel := m.c.clock.WithDeadline(ctx, entered.Add(loopLease*4/5))
	defer cancel()

	s, found, err := m.c.readWorkflow(work, m.c.db, m.in)
	if err != nil {
		return err
	}
	if !found {
		return ErrWorkflowInactive
	}
	m.out.Token = s.token()
	if s.Version != m.before.Version || m.req.Token != "" && m.req.Token != m.out.Token {
		return ErrWorkflowChanged
	}
	m.before = s
	if s.Ending {
		return errors.New("the loop said LookDone, and ends once its resources are released")
	}
	said, cmds, err := m.ask(work, migrate)
	if err != nil {
		return err
	}
	return m.settle(work, said, cmds)
}

// registered finds the migration, and the loop at the target version.
func (m *workflowMigration) registered() (LookFunc, error) {
	from, to := m.before.Version, m.req.To
	if from == to {
		return nil, fmt.Errorf("the instance is at version %d already", to)
	}
	loop := m.c.looping(m.in.aggregate)
	if loop == nil {
		return nil, fmt.Errorf("this build has no loop of %s", m.in.aggregate)
	}
	if m.target = loop.ForVersion(to); m.target == nil {
		return nil, fmt.Errorf("this build carries %s at %v, not at %d", m.in.aggregate, m.c.carriedLooks(m.in.aggregate), to)
	}
	i := slices.IndexFunc(loop.Migrations, func(d LoopMigrationDef) bool { return d.From == from && d.To == to && d.Migrate != nil })
	if i < 0 {
		return nil, fmt.Errorf("this build has no migration of %s from version %d to %d", m.in.aggregate, from, to)
	}
	return loop.Migrations[i].Migrate, nil
}

// claim takes the instance's lease, whether or not it is due or held.
func (m *workflowMigration) claim(ctx context.Context) error {
	c := m.c
	at, err := c.agentClock(ctx, c.db)
	if err != nil {
		return err
	}
	m.out.At = at
	m.lease = dueLook{aggregate: m.in.aggregate, namespace: m.in.namespace, id: m.in.id, leaseTo: at.Add(loopLease)}
	tag, err := c.db.Exec(ctx, `
		UPDATE loom_loop_due SET leased_until=$5, lease_worker=$6, lease_worker_until=$5
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4
		AND (leased_until IS NULL OR leased_until < clock_timestamp())`,
		c.reg.Service, m.in.aggregate, m.in.namespace, m.in.id, m.lease.leaseTo, c.loopWorker)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return errors.New("the instance is being looked at, or has ended: ask again")
	}
	return nil
}

// ask runs the migration function and checks what it said.
func (m *workflowMigration) ask(ctx context.Context, migrate LookFunc) (said *lookSaid, cmds []Command, err error) {
	c, in := m.c, m.in
	told := Looking{Aggregate: in.aggregate, Namespace: in.namespace, ID: in.id, At: m.out.At, Waiting: m.before.waits}
	if told.Approvals, err = c.approvalsOf(ctx, in.aggregate, in.namespace, in.id); err != nil {
		return nil, nil, err
	}
	if told.Agents, err = c.agentsOf(ctx, in.aggregate, in.namespace, in.id); err != nil {
		return nil, nil, err
	}
	if c.supervises(in.aggregate) {
		if told.Children, err = c.childrenOf(ctx, in.aggregate, in.namespace, in.id); err != nil {
			return nil, nil, err
		}
	}
	said = &lookSaid{migrating: &workflowMigrating{WorkflowMigrating: WorkflowMigrating{From: m.before.Version, To: m.req.To, Open: m.before.Open}}}
	// Every resource can be released by its name, also one that no version
	// declares any more.
	defs := slices.Clone(c.looping(in.aggregate).Resources)
	for _, held := range m.before.Open.Resources {
		if !slices.ContainsFunc(defs, func(d ResourceDef) bool { return d.Name == held.Name }) {
			defs = append(defs, ResourceDef{Name: held.Name})
		}
	}
	said.resources.defs = defs
	if len(m.before.Open.Resources) > 0 {
		if err := c.prepareLookResources(ctx, &told, &said.resources, defs); err != nil {
			return nil, nil, err
		}
		// The notes are for the look that follows.
		told.ResourceNotes, said.resources.given = nil, nil
	}
	cmds, err = func() (cmds []Command, err error) {
		defer func() {
			if r := recover(); r != nil {
				text := panics.Text(r)
				err = fmt.Errorf("the migration panicked: %s", text)
				c.log.ErrorContext(ctx, "workflow migration panicked", "aggregate", in.aggregate, "namespace", in.namespace, "id", in.id,
					"panic", text, "stack", string(debug.Stack()))
			}
		}()
		cmds, err = migrate(context.WithValue(WithLooking(withReader(ctx, c), told), lookSaidKey{}, said))
		return cmds, asked(err)
	}()
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		return nil, nil, err
	}
	if err := said.onlyMigrates(); err != nil {
		return nil, nil, err
	}
	if err := said.namesOpen(m.before.Open, m.target); err != nil {
		return nil, nil, err
	}
	// Releasing what is not held does nothing, and needs no installation.
	said.resources.intents = slices.DeleteFunc(said.resources.intents, func(i resourceIntent) bool { return !hasItem(m.before.Open.Resources, i.Name) })
	for _, cmd := range cmds {
		if cmd == nil {
			return nil, nil, errors.New("the migration returned a nil command")
		}
		m.out.Commands = append(m.out.Commands, cmd.LoomCommand())
	}
	return said, cmds, nil
}

// onlyMigrates refuses what a look can say and a migration cannot.
func (s *lookSaid) onlyMigrates() error {
	if s.resources.conflict != nil {
		return s.resources.conflict
	}
	for what, said := range map[string]bool{
		"end the loop (LookDone)":          s.done,
		"ask for an approval":              len(s.approvals) > 0,
		"ask an agent":                     len(s.agents) > 0,
		"restart a child":                  len(s.restarts) > 0,
		"hold or restart a resource":       slices.ContainsFunc(s.resources.intents, func(i resourceIntent) bool { return i.Action != resourceRelease }),
		"freeze, advance or repair a plan": s.plan != nil || len(s.operations) > 0 || len(s.repairs) > 0,
	} {
		if said {
			return fmt.Errorf("a migration cannot %s: the look that follows can", what)
		}
	}
	return nil
}

func hasItem(items []OpenItem, name string) bool {
	return slices.ContainsFunc(items, func(o OpenItem) bool { return o.Name == name })
}

// namesOpen refuses a migration that leaves out open work, or keeps what the
// loop at the target version could not go on with.
func (s *lookSaid) namesOpen(open WorkflowOpen, target *AggregateDef) error {
	var left, wrong []string
	keep := s.migrating.keep
	named := func(kind, name string, kept, ended bool, cannot string) {
		what := fmt.Sprintf("%s %q", kind, name)
		switch {
		case kept && ended:
			wrong = append(wrong, what+" is both kept and ended")
		case kept && cannot != "":
			wrong = append(wrong, what+" "+cannot)
		case !kept && !ended && !slices.Contains(left, what):
			left = append(left, what)
		}
	}
	version := s.migrating.To
	for _, w := range open.Waits {
		cannot := ""
		if isDeadlineWait(w.Name) && !slices.ContainsFunc(target.Deadlines, func(d DeadlineDef) bool { return DeadlineWait(d.Name) == w.Name }) {
			cannot = fmt.Sprintf("is of a deadline that version %d does not declare: end it (StopWaiting)", version)
		}
		ended := slices.Contains(s.stopped, w.Name) || holdsWait(s.waits, w.Name)
		named("wait", w.Name, slices.Contains(keep.Waits, w.Name), ended, cannot)
	}
	for _, a := range open.Approvals {
		named("approval", a.Name, slices.Contains(keep.Approvals, a.Name), false, "")
	}
	for _, a := range open.Agents {
		cannot := ""
		if !slices.ContainsFunc(target.Agents, func(d AgentDef) bool { return d.Name == a.Name }) {
			cannot = fmt.Sprintf("is open, and version %d does not declare it, so no look would hear the answer: migrate once it has ended", version)
		}
		named("agent request", a.Name, slices.Contains(keep.Agents, a.Name), false, cannot)
	}
	for _, r := range open.Resources {
		cannot := ""
		if r.Status != ResourceStopping && !slices.ContainsFunc(target.Resources, func(d ResourceDef) bool { return d.Name == r.Name }) {
			cannot = fmt.Sprintf("is not declared by version %d: release it (Release)", version)
		}
		ended := slices.ContainsFunc(s.resources.intents, func(i resourceIntent) bool { return i.Name == r.Name })
		named("resource", r.Name, slices.Contains(keep.Resources, r.Name), ended, cannot)
	}
	for _, o := range open.Operations {
		named("operation", o.Name, slices.Contains(keep.Operations, o.Name), false, "")
	}
	if len(left) > 0 {
		wrong = append(wrong, fmt.Sprintf("it leaves out what is open: %s. Keep each (KeepOpen), or end the wait or release the resource", strings.Join(left, ", ")))
	}
	if len(wrong) > 0 {
		return errors.New(strings.Join(wrong, "; "))
	}
	return nil
}

// settle commits the migration with its commands, or for a dry run rolls all
// of it back.
func (m *workflowMigration) settle(ctx context.Context, said *lookSaid, cmds []Command) error {
	c, in := m.c, m.in
	// The events of its commands are the instance's own doing, as a look's are.
	// Whatever key the caller's own dispatches have is not for these.
	ctx = context.WithValue(withOwnLook(ctx, in), idempotencyKey{}, nil)
	m.unit = uuid.NewString()
	ctx = WithMeta(ctx, Metadata{CorrelationID: m.unit, CausationID: "migration:" + in.aggregate + "/" + in.id.String(), Actor: m.out.Actor})
	prepare := func(ctx context.Context, tx Tx) error {
		// A dispatch that conflicts runs again, from what the function said.
		decision := *said
		return c.settleLookResources(ctx, tx, in, &decision)
	}
	settle := func(ctx context.Context, tx Tx) error {
		if err := m.settleTx(ctx, tx, said); err != nil {
			return err
		}
		if m.req.DryRun {
			return errMigrationDryRun
		}
		m.sent = true
		return nil
	}
	if !m.req.DryRun {
		return c.dispatch(ctx, prepare, settle, cmds...)
	}
	if Planning(ctx) {
		return errors.New("loom: MigrateWorkflow while planning")
	}
	// Not dispatch: it writes the version floor by itself, which would stay.
	for _, cmd := range cmds {
		if v, ok := cmd.(Validator); ok {
			if err := asked(v.Validate()); err != nil {
				return fmt.Errorf("loom: %s: %w", cmd.LoomCommand(), err)
			}
		}
	}
	if err := c.dispatchOnce(ctx, cmds, prepare, settle); !errors.Is(err, errMigrationDryRun) {
		return err
	}
	return nil
}

func (m *workflowMigration) settleTx(ctx context.Context, tx Tx, said *lookSaid) error {
	c, in := m.c, m.in
	row := []any{c.reg.Service, in.aggregate, in.namespace, in.id}
	const rowIs = ` WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4`
	lost := errors.New("the lease of the instance was lost before the migration could commit: ask again")
	// Before the row, as whoever appends an event. From here on no build appends one, also
	// none that would not note it on the row.
	if err := c.lockLog(ctx, tx); err != nil {
		return err
	}
	var one int
	err := tx.QueryRow(ctx, `SELECT 1 FROM loom_loop_due`+rowIs+` AND leased_until=$5 FOR UPDATE`, append(row, m.lease.leaseTo)...).Scan(&one)
	if errors.Is(err, ErrNoRows) {
		return lost
	}
	if err != nil {
		return err
	}
	now, _, err := c.readWorkflow(ctx, tx, in)
	if err != nil {
		return err
	}
	if appended, err := m.appended(ctx, tx); err != nil {
		return err
	} else if appended || now.fence() != m.before.fence() {
		return ErrWorkflowChanged
	}
	// The row's lock does not cover the resources.
	if err := said.namesOpen(WorkflowOpen{Resources: now.Open.Resources}, m.target); err != nil {
		return err
	}
	if err := c.releaseOpenOperations(ctx, tx, in); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE loom_operation_runs SET advanced_by=$5`+rowIs+` AND NOT joined`, append(row, m.req.To)...); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE loom_operation_plans SET advanced_by=$5`+rowIs+` AND operation_id NOT IN (
		SELECT operation_id FROM loom_operation_runs`+rowIs+`)`, append(row, m.req.To)...); err != nil {
		return err
	}
	waits, err := json.Marshal(withoutWait(settleWaits(now.waits, Looking{}, said), LoopParkedWait))
	if err != nil {
		return err
	}
	// A deadline that has fired stays so while the new version declares it.
	var fired []string
	if err := json.Unmarshal([]byte(now.Fired), &fired); err != nil {
		return fmt.Errorf("loom: invalid workflow deadlines: %w", err)
	}
	fired = slices.DeleteFunc(fired, func(name string) bool {
		return !slices.ContainsFunc(m.target.Deadlines, func(d DeadlineDef) bool { return DeadlineWait(d.Name) == name })
	})
	firedRaw, err := json.Marshal(append([]string{}, fired...))
	if err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `
		UPDATE loom_loop_due SET definition_version=$5, waits=$6, deadlines_fired=$7, version_hold=NULL,
		       parked=false, failures=0, last_error='', workflow_failure=NULL, workflow_retry_at=NULL, acting=0, acting_sent='',
		       handoff_contention=NULL, next_look=LEAST(next_look, clock_timestamp()), leased_until=NULL, lease_worker=NULL, lease_worker_until=NULL`+rowIs+`
		AND leased_until >= clock_timestamp()`, append(row, m.req.To, waits, firedRaw)...)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return lost
	}
	if m.before.missed { // the look that follows is told of it, as after a release
		if err := c.noteLoopAnswer(ctx, tx, in.aggregate, in.namespace, in.id); err != nil {
			return err
		}
	}
	after, _, err := c.readWorkflow(ctx, tx, in)
	if err != nil {
		return err
	}
	m.out.Before, m.out.After = &m.before.Open, &after.Open
	return c.writeWorkflowRecord(ctx, tx, m.out.WorkflowRecord)
}

// appended reports an event of the instance, other than the migration's own, that came after
// what the migration was told. If it is noted on the row too, the fence has it as well.
func (m *workflowMigration) appended(ctx context.Context, tx Tx) (found bool, err error) {
	err = tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM loom_events
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND version>$5 AND correlation_id<>$6)`,
		m.c.reg.Service, m.in.aggregate, m.in.namespace, m.in.id, m.before.Log, m.unit).Scan(&found)
	return found, err
}

// committed reports that the migration is on record although it ended with an
// error: the store may have committed and lost the reply.
func (m *workflowMigration) committed(ctx context.Context) (done bool) {
	if !m.sent {
		return false
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	r := m.out.WorkflowRecord
	err := m.c.db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM loom_workflow_audit
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND action=$5 AND outcome=$6 AND to_version=$7 AND actor=$8 AND at=$9)`,
		m.c.reg.Service, m.in.aggregate, m.in.namespace, m.in.id, r.Action, workflowDone, r.To, r.Actor, r.At).Scan(&done)
	return err == nil && done
}
