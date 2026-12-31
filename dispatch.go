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
// snapshot, commit. Conflicts retry the whole unit against fresh state.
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
		return errors.New("loom: Dispatch while planning: a plan runs nothing — return the commands from the reaction")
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
	names := make([]string, len(cmds))
	for i, cmd := range cmds {
		names[i] = cmd.LoomCommand()
		if v, ok := c.reg.validator(cmd); ok {
			if err := v.Validate(); err != nil {
				return fmt.Errorf("loom: %s: %w", cmd.LoomCommand(), err)
			}
		}
	}
	attrs := append(metaAttrs(MetaFrom(ctx)), attribute.StringSlice("loom.commands", names))
	ctx, end := c.tel.span(ctx, "loom.dispatch", attrs...)
	start := time.Now()
	defer func() {
		end(err)
		c.tel.dispatchDur.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(c.tel.service))
		c.tel.count(ctx, c.tel.dispatches, 1)
	}()

	if err = c.keepVersionFloor(ctx); err != nil {
		return err
	}
	stored := keyUseOf(ctx) != nil // the commands were opened, by a caller who can do it again
	for attempt, replaced := 0, 0; attempt <= c.retries; attempt++ {
		err = c.dispatchOnce(ctx, cmds, prepare, settle)
		// dispatchOnce answers this one as it is. An error of the service is not asked what it is: it can answer the caller only once.
		if replaced++; err == errKeyReplaced && !stored && replaced < keyAttempts {
			attempt--
			continue
		}
		said := asked(err)
		var stuck *LogLockError
		if errors.As(said, &stuck) {
			// the unit's transaction is rolled back and its connection
			// returned: name the holder now, loudly
			stuck.Holder = c.logLockHolder()
			c.log.ErrorContext(ctx, "loom: log lock wait exceeded", "commands", names, "waited", stuck.Waited.String(),
				"holder_pid", stuck.Holder.PID, "holder_state", stuck.Holder.State,
				"holder_since", stuck.Holder.Since, "holder_query", stuck.Holder.Query)
			return err
		}
		var conflict *ConflictError
		if !errors.As(said, &conflict) {
			return err
		}
		c.tel.count(ctx, c.tel.conflicts, 1)
		c.log.WarnContext(ctx, "dispatch conflict, retrying", "attempt", attempt+1, "error", err)
	}
	return err
}

func (c *Client) dispatchOnce(ctx context.Context, cmds []Command, prepare, settle func(context.Context, Tx) error) (err error) {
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
	ctx, floors := c.trackFloors(ctx)
	of := attemptDispatchOf(ctx)
	if of != nil {
		of.asked, of.began = false, c.workflowNow() // an earlier try was rolled back
	}

	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if of == nil { // a dispatch that the reaction makes itself is asked with its attempt
		if err := c.ownsLetter(ctx, tx); err != nil {
			return err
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
		return err
	}

	if prepare != nil {
		if err := prepare(ctx, tx); err != nil {
			return err
		}
	}

	var published, batched bool
	if run {
		if of != nil && of.a.version > 0 {
			if err := of.note(ctx, tx); err != nil {
				return err
			}
		}
		published, batched, err = c.runUnit(ctx, tx, cmds, meta, nil)
		if err != nil {
			return err
		}
		if of != nil && !of.asked {
			if err := of.ask(ctx, tx, `''`); err != nil {
				return err
			}
		}
		if of != nil {
			if err := of.commits(ctx, tx); err != nil {
				return err
			}
		}
	}
	if settle != nil {
		if err := settle(ctx, tx); err != nil {
			return err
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
		return err
	}
	c.floorsCommitted(floors)
	c.broadcastLog() // local fast path
	c.notifyLog()    // other instances, via LISTEN
	if published {
		c.nudgeRelay()
	}
	if batched {
		c.nudgeBatches()
	}
	return nil
}

// runUnit is a unit of work's body on tx: each command handled, its
// events appended and queued for the bus, every subscribed policy run on
// each event, and the commands the policies answer with handled in turn,
// to maxPolicyDepth. Dispatch commits what it wrote; a plan (plans.go)
// passes the scope it records under and rolls it back.
func (c *Client) runUnit(ctx context.Context, tx Tx, cmds []Command, meta Metadata, plan *planScope) (published, batched bool, err error) {
	ctx = withLedgerUnit(ctx)
	type queued struct {
		cmd   Command
		cause string
		// by is the policy whose answer this command is; empty for the
		// unit's own commands
		by string
	}
	tap := commandTapOf(ctx) // nil but in a replay
	tap.begin()
	queue := make([]queued, 0, len(cmds))
	for _, cmd := range cmds {
		queue = append(queue, queued{cmd: cmd, cause: meta.CausationID})
	}

	for depth := 0; len(queue) > 0; depth++ {
		if depth > maxPolicyDepth {
			return false, false, fmt.Errorf("loom: policy chain exceeded depth %d — schema cycle?", maxPolicyDepth)
		}
		batch := queue
		queue = nil

		for _, q := range batch {
			cmdMeta := Metadata{
				CorrelationID: meta.CorrelationID,
				CausationID:   q.cause,
				Actor:         meta.Actor,
			}
			tap.note(q.cmd, cmdMeta)
			// timer and batch wrappers join the transaction instead of
			// executing
			switch w := q.cmd.(type) {
			case *scheduledCommand:
				if err := c.writeTimer(ctx, tx, w, cmdMeta); err != nil {
					return false, false, err
				}
				continue
			case *cancelTimer:
				if err := c.deleteTimer(ctx, tx, w); err != nil {
					return false, false, err
				}
				continue
			case *asBatch:
				ns, _ := w.CommandTarget()
				id := w.id
				if id == uuid.Nil {
					id = uuid.New()
				}
				if err := c.enqueueBatchTx(ctx, tx, id, ns, w.cmds); err != nil {
					return false, false, err
				}
				batched = true
				continue
			}
			newEvents, err := c.handleCommand(ctx, tx, q.cmd, cmdMeta)
			if err != nil {
				return false, false, err
			}
			for _, evt := range newEvents {
				def := c.reg.eventDef(evt.Type)
				if def != nil && def.Publish {
					if err := c.enqueueOutbox(ctx, tx, evt); err != nil {
						return false, false, err
					}
					published = true
				}
				planned := plan.emitted(evt, q.cmd, q.by)
				for _, p := range c.reg.Policies {
					if !contains(p.Events, evt.Type) {
						continue
					}
					if err := ctx.Err(); err != nil {
						return false, false, err
					}
					followups, err := p.React(ctx, evt)
					if err != nil {
						return false, false, fmt.Errorf("policy %s on %s: %w", p.Name, evt.Type, err)
					}
					planned.decided("policy", p.Name, followups)
					for _, f := range followups {
						queue = append(queue, queued{cmd: f, cause: fmt.Sprintf("evt:%d", evt.GlobalSeq), by: "policy " + p.Name})
					}
				}
			}
		}
	}
	return published, batched, nil
}

func (c *Client) handleCommand(ctx context.Context, tx Tx, cmd Command, meta Metadata) ([]*Event, error) {
	cmdName := cmd.LoomCommand()
	agg, def := c.reg.aggregateForCommand(cmdName)
	if def == nil {
		if rec, rdef := c.reg.recordForCommand(cmdName); rdef != nil {
			return c.handleRecordCommand(ctx, tx, rec, rdef, cmd, meta)
		}
		if l := c.reg.ledgerForCommand(cmdName); l != nil {
			return c.handleLedgerCommand(ctx, tx, l, cmd, meta)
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
	if err := stalePlan(ctx, cmd, version); err != nil {
		return nil, err
	}

	if err := ctx.Err(); err != nil { // it may have ended while the state was read
		return nil, err
	}
	payloads, err := def.Handle(ctx, state, cmd)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", cmdName, err)
	}

	events := make([]*Event, 0, len(payloads))
	for _, payload := range payloads {
		name, sv, err := c.eventNameOf(payload)
		if err != nil {
			return nil, err
		}
		if !contains(def.Emits, name) {
			return nil, &ContractError{Command: cmdName, Emitted: name}
		}
		version++
		evt := &Event{
			Service:       c.reg.Service,
			Namespace:     namespace,
			AggregateType: agg.Name,
			AggregateID:   id,
			Version:       version,
			Type:          name,
			SchemaVersion: sv,
			At:            c.workflowNow(),
			Meta:          meta,
			Data:          payload,
			Command:       cmdName,
		}
		if err := state.Fold(name, payload); err != nil {
			return nil, err
		}
		events = append(events, evt)
	}
	if len(events) == 0 {
		return nil, nil
	}

	// a snapshot due this dispatch is sealed before appendEvents takes the
	// log lock, same as every event's own @pii fields: sealSnapshot's
	// encryptFields call can mint or unwrap the stream's data key through
	// KeyWrapper, a KMS round trip that must never run while that lock is
	// held (see appendEvents, sealSnapshot).
	needSnapshot := false
	var sealedSnapshot []byte
	if agg.SnapshotEvery > 0 && !source.old {
		first := events[0].Version - 1
		if version/agg.SnapshotEvery > first/agg.SnapshotEvery {
			needSnapshot = true
			var err error
			if sealedSnapshot, err = c.sealSnapshot(ctx, tx, agg, namespace, id, state); err != nil {
				return nil, err
			}
		}
	}

	if err := c.appendEvents(ctx, tx, events); err != nil {
		return nil, err
	}

	// @table aggregate: mirror the folded state into the typed row in the
	// same transaction — the read model can never lag the command
	if ts := c.tables[agg.Name]; ts != nil {
		args, err := ts.upsertArgs(c.reg.Service, namespace, id, state)
		if err != nil {
			return nil, fmt.Errorf("loom: %s table mirror: %w", agg.Name, err)
		}
		if _, err := tx.Exec(ctx, ts.upsert, args...); err != nil {
			return nil, fmt.Errorf("loom: %s table mirror: %w", agg.Name, err)
		}
	}

	if needSnapshot {
		if err := c.writeSnapshot(ctx, tx, agg, namespace, id, sealedSnapshot, version, snapshotShape(agg, state)); err != nil {
			return nil, err
		}
	}
	return events, nil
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

	events := make([]*Event, 0, len(payloads))
	v := version
	for _, payload := range payloads {
		name, sv, err := c.eventNameOf(payload)
		if err != nil {
			return nil, err
		}
		if !contains(def.Emits, name) {
			return nil, &ContractError{Command: def.Name, Emitted: name}
		}
		v++
		events = append(events, &Event{
			Service:       c.reg.Service,
			Namespace:     namespace,
			AggregateType: rec.Name,
			AggregateID:   id,
			Version:       v,
			Type:          name,
			SchemaVersion: sv,
			At:            c.workflowNow(),
			Meta:          meta,
			Data:          payload,
			Command:       def.Name,
		})
	}
	if len(events) > 0 {
		if err := c.appendEvents(ctx, tx, events); err != nil {
			return nil, err
		}
	} else {
		v = version + 1 // state-only write still advances the row version
	}

	out, err := json.Marshal(state)
	if err != nil {
		return nil, err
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
	return events, nil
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
