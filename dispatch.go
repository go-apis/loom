package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// maxPolicyDepth bounds policy → command → event → policy chains inside one
// unit of work; hitting it is always a schema design error (a cycle).
const maxPolicyDepth = 10

// Dispatch runs commands in one unit of work: load state, handle, append
// events (checked against each command's emit contract), run subscribed
// policies in the same transaction, write outbox rows for published events,
// snapshot, commit. Conflicts, and PostgreSQL aborting the transaction to
// break a deadlock, retry the whole unit against fresh state.
// Validator lets generated commands reject bad payloads (enum values
// outside their set) before any handler runs. loom generate emits it on
// commands that need it; hand-written commands may implement it too.
type Validator interface {
	Validate() error
}

// After Close it returns ErrClosed.
func (c *Client) Dispatch(ctx context.Context, cmds ...Command) error {
	ctx, err := c.fenceDispatch(ctx)
	if err != nil {
		return err
	}
	return c.dispatch(ctx, nil, nil, cmds...)
}

// A supervised turn can commit its handoff together with its commands.
func (c *Client) dispatch(ctx context.Context, prepare, settle func(context.Context, Tx) error, cmds ...Command) (err error) {
	// a handler or reaction a plan is running returns its commands; one
	// that dispatched them itself would do what the plan only works out
	if Planning(ctx) {
		return errPlanningDispatch
	}
	ctx, leave, err := c.enter(ctx, "dispatch")
	if err != nil {
		return err
	}
	defer leave()
	if c.isolated != nil {
		tapped, done := c.tapCommands(ctx, cmds)
		ctx = tapped
		defer func() { done(err) }()
	}
	ctx, names, end, err := c.startDispatch(ctx, cmds)
	if err != nil {
		return err
	}
	defer func() { end(err) }()

	if err = c.keepVersionFloor(ctx); err != nil {
		return err
	}
	stored := keyUseOf(ctx) != nil // the commands were opened, by a caller who can do it again
	for attempt, replaced := 0, 0; attempt <= c.retries; attempt++ {
		var deadlocked bool
		deadlocked, err = c.dispatchOnce(ctx, cmds, prepare, settle)
		// dispatchOnce answers this one as it is. An error of the service is not asked what it is: it can answer the caller only once.
		if replaced++; err == errKeyReplaced && !stored && replaced < keyAttempts {
			attempt--
			continue
		}
		said := asked(err)
		// the unit's transaction is rolled back and its connection
		// returned: name the holder now, loudly
		if c.nameLogLockHolder(ctx, said, names) {
			return err
		}
		var conflict *ConflictError
		if !deadlocked && !errors.As(said, &conflict) {
			return err
		}
		c.tel.count(ctx, c.tel.conflicts, 1)
		c.log.WarnContext(ctx, "dispatch conflict, retrying", "attempt", attempt+1, "error", err)
		if deadlocked && attempt < c.retries {
			// done or not, the next attempt's Begin answers for ctx
			select {
			case <-time.After(deadlockPause):
			case <-ctx.Done():
			}
		}
	}
	return err
}

// errPlanningDispatch is a Dispatch from a handler or reaction that a plan runs.
var errPlanningDispatch = errors.New("loom: Dispatch while planning: a plan runs nothing — return the commands from the reaction")

// startDispatch checks the commands of a dispatch and opens its span, which
// end closes with the dispatch's outcome.
func (c *Client) startDispatch(ctx context.Context, cmds []Command) (dctx context.Context, names []string, end func(error), err error) {
	if Planning(ctx) {
		return nil, nil, nil, errPlanningDispatch
	}
	names = make([]string, len(cmds))
	for i, cmd := range cmds {
		names[i] = cmd.LoomCommand()
		if v, ok := cmd.(Validator); ok {
			if err := v.Validate(); err != nil {
				return nil, nil, nil, fmt.Errorf("loom: %s: %w", cmd.LoomCommand(), err)
			}
		}
	}
	attrs := append(metaAttrs(MetaFrom(ctx)), attribute.StringSlice("loom.commands", names))
	ctx, endSpan := c.tel.span(ctx, "loom.dispatch", attrs...)
	start := time.Now()
	return ctx, names, func(err error) {
		endSpan(err)
		c.tel.dispatchDur.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(c.tel.service))
		c.tel.count(ctx, c.tel.dispatches, 1)
	}, nil
}

// nameLogLockHolder reports whether err is a *LogLockError, and if so fills
// in and logs who holds the lock.
func (c *Client) nameLogLockHolder(ctx context.Context, err error, names []string) bool {
	var stuck *LogLockError
	if !errors.As(err, &stuck) {
		return false
	}
	stuck.Holder = c.logLockHolder()
	c.log.ErrorContext(ctx, "loom: log lock wait exceeded", "commands", names, "waited", stuck.Waited.String(),
		"holder_pid", stuck.Holder.PID, "holder_state", stuck.Holder.State,
		"holder_since", stuck.Holder.Since, "holder_query", stuck.Holder.Query)
	return true
}

// dispatchOnce makes one attempt. deadlocked reports that PostgreSQL aborted
// its transaction to break a deadlock, so that nothing of it was committed.
func (c *Client) dispatchOnce(ctx context.Context, cmds []Command, prepare, settle func(context.Context, Tx) error) (deadlocked bool, err error) {
	// What it opens and what it seals of a stream is under one key.
	ctx, use := c.trackKeys(ctx)
	defer func() {
		if err != nil && use.lost() { // however the handler put it
			err = errKeyReplaced
		}
	}()
	meta := MetaFrom(ctx)
	if meta.CorrelationID == "" {
		meta.CorrelationID = uuid.NewString()
	}
	of := attemptDispatchOf(ctx)
	if of != nil {
		of.asked, of.began = false, c.workflowNow() // an earlier try was rolled back
	}

	tx, err := c.db.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	if of == nil { // a dispatch that the reaction makes itself is asked with its attempt
		if err := c.ownsLetter(ctx, tx); err != nil {
			return false, err
		}
	}
	// handlers and policies read on this transaction: it holds the log
	// lock from its first append, so a read that waited for a pooled
	// connection would wait on the dispatches queued behind that lock
	// (reader.go)
	ctx = withTxReader(ctx, c, tx)

	// a repeat of a dispatch that already committed under the caller's
	// key does nothing (idempotency.go)
	run, err := c.claimIdempotency(ctx, tx, cmds)
	if err != nil || (!run && settle == nil) {
		return deadlockAborted(tx, err), err
	}

	if prepare != nil {
		if err := prepare(ctx, tx); err != nil {
			return deadlockAborted(tx, err), err
		}
	}

	var published, batched bool
	if run {
		if of != nil && of.a.version > 0 {
			if err := of.note(ctx, tx); err != nil {
				return deadlockAborted(tx, err), err
			}
		}
		published, batched, err = c.runUnit(ctx, tx, cmds, meta, nil)
		if err != nil {
			return deadlockAborted(tx, err), err
		}
		if of != nil && !of.asked {
			if err := of.ask(ctx, tx, `''`); err != nil {
				return deadlockAborted(tx, err), err
			}
		}
		if of != nil {
			if err := of.commits(ctx, tx); err != nil {
				return deadlockAborted(tx, err), err
			}
		}
	}
	if settle != nil {
		if err := settle(ctx, tx); err != nil {
			return deadlockAborted(tx, err), err
		}
	}

	// No NOTIFY inside the transaction: a transaction that has queued one
	// takes a cluster-wide lock at commit and holds it until the
	// notification is queued, so every append serialised on it as well as
	// on the log lock. Other instances are told after commit, coalesced
	// (notifyLog); a crash between commit and that notify leaves them to
	// their poll, as for any lost wake.
	commit, cancel := c.committing(ctx)
	err = tx.Commit(commit)
	cancel()
	if err != nil {
		return commitDeadlocked(err), err
	}
	c.announce(published, batched)
	return false, nil
}

// announce wakes whoever follows the log once a unit of work has committed,
// and the relay and the batch runner if it left them something.
func (c *Client) announce(published, batched bool) {
	c.broadcastLog() // local fast path
	c.notifyLog()    // other instances, via LISTEN
	if published {
		c.nudgeRelay()
	}
	if batched {
		c.nudgeBatches()
	}
}

// deadlockCode is the SQLSTATE of a transaction PostgreSQL aborted to break
// a deadlock.
const deadlockCode = "40P01"

// deadlockPause comes before a deadlock's retry. The transaction it was
// aborted for has yet to wake and take the lock it gave up: a retry that
// took that lock first would deadlock with it again.
const deadlockPause = 20 * time.Millisecond

// deadlockAborted reports whether err, from before the commit, is a deadlock
// that aborted tx itself: a handler can return one from a database of its
// own. Called before tx is rolled back, while its status can be read.
func deadlockAborted(tx Tx, err error) bool {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != deadlockCode {
		return false
	}
	pg := nativePGTx(tx)
	return pg != nil && pg.tx.Conn().PgConn().TxStatus() == 'E'
}

// commitDeadlocked reports whether err is PostgreSQL's own answer to a commit
// that a deadlock aborted, as one in a deferred constraint does. Only the bare
// answer says that nothing was committed. Any other failure, such as a lost
// connection, may follow a commit that stood, whatever else it wraps.
func commitDeadlocked(err error) bool {
	pgErr, ok := err.(*pgconn.PgError)
	return ok && pgErr.Code == deadlockCode
}

// runUnit is a unit of work's body on tx: each command handled, its
// events appended and queued for the bus, every subscribed policy run on
// each event, and the commands the policies answer with handled in turn,
// to maxPolicyDepth. Dispatch commits what it wrote; a plan (plans.go)
// passes the scope it records under and rolls it back.
func (c *Client) runUnit(ctx context.Context, tx Tx, cmds []Command, meta Metadata, plan *planScope) (published, batched bool, err error) {
	u := &unit{c: c, tx: tx, meta: meta, plan: plan, tap: commandTapOf(ctx)}
	if err := u.run(ctx, cmds); err != nil {
		return false, false, err
	}
	return u.published, u.batched, nil
}

// unit is one run of runUnit.
type unit struct {
	c    *Client
	tx   Tx
	meta Metadata
	plan *planScope
	tap  *commandTap // nil but in a replay
	// grouped handles commands to different streams together
	// (dispatch_group.go)
	grouped bool

	queue              []queuedCommand
	published, batched bool
}

type queuedCommand struct {
	cmd   Command
	cause string
	// by is the policy whose answer this command is; empty for the
	// unit's own commands
	by string
}

func (u *unit) run(ctx context.Context, cmds []Command) error {
	u.tap.begin()
	for _, cmd := range cmds {
		u.queue = append(u.queue, queuedCommand{cmd: cmd, cause: u.meta.CausationID})
	}
	for depth := 0; len(u.queue) > 0; depth++ {
		if depth > maxPolicyDepth {
			return fmt.Errorf("loom: policy chain exceeded depth %d — schema cycle?", maxPolicyDepth)
		}
		batch := u.queue
		u.queue = nil

		for len(batch) > 0 {
			if u.grouped {
				if g := u.group(batch); len(g.items) > 1 {
					if err := g.run(ctx); err != nil {
						return err
					}
					batch = batch[len(g.items):]
					continue
				}
			}
			if err := u.handle(ctx, batch[0]); err != nil {
				return err
			}
			batch = batch[1:]
		}
	}
	return nil
}

// metaOf is the metadata of the events q's command emits.
func (u *unit) metaOf(q queuedCommand) Metadata {
	return Metadata{
		CorrelationID: u.meta.CorrelationID,
		CausationID:   q.cause,
		Actor:         u.meta.Actor,
	}
}

func (u *unit) handle(ctx context.Context, q queuedCommand) error {
	c, tx := u.c, u.tx
	u.tap.note(q.cmd, u.metaOf(q))
	// timer and batch wrappers join the transaction instead of
	// executing
	switch w := q.cmd.(type) {
	case *scheduledCommand:
		return c.writeTimer(ctx, tx, w, u.metaOf(q))
	case *cancelTimer:
		return c.deleteTimer(ctx, tx, w)
	case *asBatch:
		ns, _ := w.CommandTarget()
		id := w.id
		if id == uuid.Nil {
			id = uuid.New()
		}
		if err := c.enqueueBatchTx(ctx, tx, id, ns, w.cmds); err != nil {
			return err
		}
		u.batched = true
		return nil
	}
	newEvents, err := c.handleCommand(ctx, tx, q.cmd, u.metaOf(q))
	if err != nil {
		return err
	}
	for _, evt := range newEvents {
		if c.publishes(evt) {
			if err := c.enqueueOutbox(ctx, tx, evt); err != nil {
				return err
			}
			u.published = true
		}
		if err := u.react(ctx, q, evt); err != nil {
			return err
		}
	}
	return nil
}

// publishes reports whether evt goes to the bus.
func (c *Client) publishes(evt *Event) bool {
	def := c.reg.eventDef(evt.Type)
	return def != nil && def.Publish
}

// react runs the policies subscribed to evt, which q's command emitted, and
// queues the commands they answer with.
func (u *unit) react(ctx context.Context, q queuedCommand, evt *Event) error {
	planned := u.plan.emitted(evt, q.cmd, q.by)
	for _, p := range u.c.reg.Policies {
		if !contains(p.Events, evt.Type) {
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		followups, err := p.React(ctx, evt)
		if err != nil {
			return fmt.Errorf("policy %s on %s: %w", p.Name, evt.Type, err)
		}
		planned.decided("policy", p.Name, followups)
		for _, f := range followups {
			u.queue = append(u.queue, queuedCommand{cmd: f, cause: fmt.Sprintf("evt:%d", evt.GlobalSeq), by: "policy " + p.Name})
		}
	}
	return nil
}

func (c *Client) handleCommand(ctx context.Context, tx Tx, cmd Command, meta Metadata) ([]*Event, error) {
	cmdName := cmd.LoomCommand()
	if seed, ok := cmd.(*settingSeed); ok {
		return c.handleSettingSeed(ctx, tx, seed, meta)
	}
	if rows, ok := cmd.(*SeriesAppend); ok {
		return nil, c.handleSeriesAppend(ctx, tx, rows)
	}
	if newSettingCommand(cmdName) != nil {
		return c.handleSettingCommand(ctx, tx, cmd, meta)
	}
	agg, def := c.reg.aggregateForCommand(cmdName)
	if def == nil {
		if rec, rdef := c.reg.recordForCommand(cmdName); rdef != nil {
			return c.handleRecordCommand(ctx, tx, rec, rdef, cmd, meta)
		}
		return nil, fmt.Errorf("loom: nothing handles command %s", cmdName)
	}
	namespace, id := cmd.CommandTarget()
	if namespace == "" {
		return nil, fmt.Errorf("loom: command %s has no namespace", cmdName)
	}

	source := foldSource{protected: true} // so that no event is looked up for it
	state, version, err := c.foldState(ctx, tx, agg, namespace, id, &source)
	if err != nil {
		return nil, err
	}
	events, err := c.runAggregate(ctx, agg, def, cmd, meta, state, version)
	if err != nil {
		return nil, err
	}
	left := outcomesOf(ctx, tx)
	if len(events) == 0 {
		left.left(agg.Name, namespace, id, state, version, false)
		return nil, nil
	}
	version = events[len(events)-1].Version

	// a snapshot due this dispatch is sealed before appendEvents takes the
	// log lock, same as every event's own @pii fields: sealSnapshot's
	// encryptFields call can mint or unwrap the stream's data key through
	// KeyWrapper, a KMS round trip that must never run while that lock is
	// held (see appendEvents, sealSnapshot).
	needSnapshot := !source.old && snapshotDue(agg, events)
	var sealedSnapshot []byte
	if needSnapshot {
		if sealedSnapshot, err = c.sealSnapshot(ctx, tx, agg, namespace, id, state); err != nil {
			return nil, err
		}
	}

	if err := c.appendEvents(ctx, tx, events); err != nil {
		return nil, err
	}

	// @table aggregate: mirror the folded state and its version into the typed row in the
	// same transaction — the read model can never lag the command
	if ts := c.tables[agg.Name]; ts != nil {
		args, err := ts.mirrorArgs(c.reg.Service, namespace, id, state, version)
		if err != nil {
			return nil, fmt.Errorf("loom: %s table mirror: %w", agg.Name, err)
		}
		if _, err := tx.Exec(ctx, ts.mirrorUpsert, args...); err != nil {
			return nil, fmt.Errorf("loom: %s table mirror: %w", agg.Name, err)
		}
	}

	if needSnapshot {
		if err := c.writeSnapshot(ctx, tx, agg, namespace, id, sealedSnapshot, version, snapshotShape(agg, state)); err != nil {
			return nil, err
		}
	}
	left.left(agg.Name, namespace, id, state, version, true)
	return events, nil
}

// runAggregate handles cmd on state and folds what it emits into it.
func (c *Client) runAggregate(ctx context.Context, agg *AggregateDef, def *CommandDef, cmd Command, meta Metadata, state AggregateState, version int) ([]*Event, error) {
	if err := stalePlan(ctx, cmd, version); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil { // it may have ended while the state was read
		return nil, err
	}
	payloads, err := def.Handle(ctx, state, cmd)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", def.Name, err)
	}
	events, err := c.newEvents(agg.Name, def.Name, def.Emits, cmd, meta, version, payloads)
	if err != nil {
		return nil, err
	}
	for _, evt := range events {
		if err := state.Fold(evt.Type, evt.Data); err != nil {
			return nil, err
		}
	}
	return events, nil
}

// newEvents is a command's payloads as the events that follow version on its
// stream, each checked against the command's emit contract.
func (c *Client) newEvents(streamType, command string, emits []string, cmd Command, meta Metadata, version int, payloads []any) ([]*Event, error) {
	namespace, id := cmd.CommandTarget()
	events := make([]*Event, 0, len(payloads))
	for _, payload := range payloads {
		name, sv, err := c.eventNameOf(payload)
		if err != nil {
			return nil, err
		}
		if !contains(emits, name) {
			return nil, &ContractError{Command: command, Emitted: name}
		}
		version++
		events = append(events, &Event{
			Service:       c.reg.Service,
			Namespace:     namespace,
			AggregateType: streamType,
			AggregateID:   id,
			Version:       version,
			Type:          name,
			SchemaVersion: sv,
			At:            c.workflowNow(),
			Meta:          meta,
			Data:          payload,
			Command:       command,
		})
	}
	return events, nil
}

// snapshotDue reports whether events took their stream over a multiple of
// SnapshotEvery.
func snapshotDue(agg *AggregateDef, events []*Event) bool {
	if agg.SnapshotEvery <= 0 || len(events) == 0 {
		return false
	}
	first, last := events[0].Version-1, events[len(events)-1].Version
	return last/agg.SnapshotEvery > first/agg.SnapshotEvery
}

// handleRecordCommand runs a command against a state-of-record object: the
// row (not the log) is the source of truth. The row lock serializes
// writers; emitted events land in the log as announcements with the
// record's stream identity.
func (c *Client) handleRecordCommand(ctx context.Context, tx Tx, rec *RecordDef, def *RecordCommandDef, cmd Command, meta Metadata) ([]*Event, error) {
	namespace, id := cmd.CommandTarget()
	if namespace == "" {
		return nil, fmt.Errorf("loom: command %s has no namespace", def.Name)
	}

	state := rec.NewState()
	version := 0
	var data []byte
	var updated time.Time
	err := tx.QueryRow(ctx, `
		SELECT version, data, updated_at FROM loom_records
		WHERE service=$1 AND namespace=$2 AND record_type=$3 AND id=$4
		FOR UPDATE`,
		c.reg.Service, namespace, rec.Name, id).Scan(&version, &data, &updated)
	existed := true
	if errors.Is(err, pgx.ErrNoRows) {
		existed = false
	} else if err != nil {
		return nil, err
	} else {
		if data, err = c.decryptFields(ctx, tx, namespace, id, data, rec.StatePII, sealedWhen{at: updated}); err != nil {
			return nil, fmt.Errorf("record %s/%s: %w", rec.Name, id, err)
		}
		if err := json.Unmarshal(data, state); err != nil {
			return nil, fmt.Errorf("record %s/%s: %w", rec.Name, id, err)
		}
	}
	left := outcomesOf(ctx, tx)
	before, err := left.recordBefore(state)
	if err != nil {
		return nil, err
	}
	events, err := c.runRecord(ctx, rec, def, cmd, meta, state, version)
	if err != nil {
		return nil, err
	}
	out, err := json.Marshal(state)
	if err != nil {
		return nil, err
	}
	if left.untouched(existed, events, before, out) {
		left.left(rec.Name, namespace, id, state, version, false)
		return nil, nil
	}
	v := version + len(events)
	if len(events) > 0 {
		if err := c.appendEvents(ctx, tx, events); err != nil {
			return nil, err
		}
	} else {
		v = version + 1 // state-only write still advances the row version
	}

	if out, err = c.encryptFields(ctx, tx, namespace, id, out, rec.StatePII); err != nil {
		return nil, err
	}
	if existed {
		_, err = tx.Exec(ctx, `
			UPDATE loom_records SET version=$5, data=$6, updated_at=now()
			WHERE service=$1 AND namespace=$2 AND record_type=$3 AND id=$4`,
			c.reg.Service, namespace, rec.Name, id, v, out)
	} else {
		_, err = tx.Exec(ctx, `
			INSERT INTO loom_records (service, namespace, record_type, id, version, data)
			VALUES ($1,$2,$3,$4,$5,$6)`,
			c.reg.Service, namespace, rec.Name, id, v, out)
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return nil, &ConflictError{AggregateType: rec.Name, AggregateID: id, Version: v}
		}
	}
	if err != nil {
		return nil, err
	}
	left.left(rec.Name, namespace, id, state, v, true)
	return events, nil
}

// runRecord handles cmd on a record's state, which the handler changes.
func (c *Client) runRecord(ctx context.Context, rec *RecordDef, def *RecordCommandDef, cmd Command, meta Metadata, state any, version int) ([]*Event, error) {
	if err := stalePlan(ctx, cmd, version); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil { // it may have ended while the state was read
		return nil, err
	}
	payloads, err := def.Handle(ctx, state, cmd)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", def.Name, err)
	}
	return c.newEvents(rec.Name, def.Name, def.Emits, cmd, meta, version, payloads)
}

func (c *Client) eventNameOf(payload any) (string, int, error) {
	de, ok := payload.(DomainEvent)
	if !ok {
		return "", 0, fmt.Errorf("loom: handler returned %T, which is not a generated event", payload)
	}
	name := de.LoomEvent()
	def := c.reg.eventDef(name)
	if def == nil {
		return "", 0, &UnknownEventError{Type: name}
	}
	return def.Name, def.SchemaVersion, nil
}

func contains(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}
