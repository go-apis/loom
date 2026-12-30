package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// A dead letter redriven as another version (ADR 0022). A delivery keeps the
// version it began with, so this is a migration of it: somebody asks for it,
// with a reason, and it leaves a record. It is refused while an effect of the
// delivery is in doubt. The new version may have another name for that effect,
// would not find it, and would make the call a second time.

// WorkflowRedrive asks to redrive a dead letter as another version.
type WorkflowRedrive struct {
	// To is the version whose reaction runs. The build has to carry it, and it
	// has to react to the event.
	To     int
	Reason string
}

// RedriveDeadLetterAs moves the delivery of a dead letter to another version of
// its process, records that, and then redrives it as RedriveDeadLetter does.
// The actor is ctx's Metadata.Actor (WithMeta).
//
// A refusal wraps ErrWorkflowMigrationRefused and is recorded: no actor or
// reason, no such version, an effect in doubt (settle it with ResolveEffect
// first), a delivery that another attempt has settled, or one at which another
// attempt has made a call or a dispatch and has not ended. If the process of that
// attempt died, that counts for a minute after the last that it did, or until its only
// call is resolved with the call's result. An event of the service's own log is refused for
// a minute too, and the error says until when, if a process without versions has parked it, or
// an instance that had taken over less than a minute before: another leader may be at it and have dispatched without a record. A letter of a
// timer or of a ReplayProcess has no version, nor has one of an event from the bus that names
// this service as its source, and one that is being redriven answers
// ErrDeadLetterRedriving, all unrecorded.
//
// If the record's Outcome is "done" the delivery is at the new version, also if
// the reaction then failed and an error is answered: the letter stays, and a
// plain redrive goes on at that version. **An effect that is done under a name
// that only the old version uses is not known to the new one.** The record's
// Before.Effects lists them: they are of attempts that have ended.
//
// Another attempt that is under way at the old version and has done nothing yet, from
// the bus, the log, a retry or another letter, makes no call and no dispatch from then
// on, and gets ErrDeliveryLost. But if the delivery is moved back to that version while the
// attempt stalls, the attempt goes on (ADR 0022, known limits).
//
// It waits for the dispatches of reactions that are open in the store, at most
// Config.LogLockWait, and is refused if they take longer. Those that begin meanwhile wait for it.
func (c *Client) RedriveDeadLetterAs(ctx context.Context, id int64, req WorkflowRedrive) (record WorkflowRecord, err error) {
	err = c.redriveLetter(ctx, id, func(ctx context.Context, claim redriveClaim, runner string, raw []byte) (err error) {
		record, err = c.moveDelivery(ctx, claim, runner, raw, req)
		return err
	})
	return record, bare(err)
}

// moveDelivery changes the version of the delivery of a letter that the caller
// has claimed.
func (c *Client) moveDelivery(ctx context.Context, claim redriveClaim, runner string, raw []byte, req WorkflowRedrive) (WorkflowRecord, error) {
	of, err := c.openLetterDelivery(ctx, c.db, runner, "", raw)
	if err != nil {
		return WorkflowRecord{}, err
	}
	if of == nil || of.replay {
		return WorkflowRecord{}, fmt.Errorf("%w: dead letter %d belongs to %s, which has no version", ErrWorkflowMigrationRefused, claim.id, runner)
	}
	if of.itself {
		return WorkflowRecord{}, fmt.Errorf("%w: the event of dead letter %d came from the bus and names this service as its source, so its delivery has no version of its own", ErrWorkflowMigrationRefused, claim.id)
	}
	r := WorkflowRecord{Action: workflowMigrate, Outcome: workflowDone, Instance: envelopeInstance(raw), Process: of.process, Event: of.key(),
		To: req.To, Actor: MetaFrom(ctx).Actor, Reason: req.Reason, Release: c.release, Generation: max(c.gen.n, 0), At: c.workflowNow()}
	state, err := c.deliveryState(ctx, c.db, *of)
	if err != nil {
		return r, err
	}
	if r.From = max(state.version, -state.version); r.From == 0 {
		if r.From, err = c.startedAt(ctx, *of, of.parkedAt); err != nil {
			return r, err
		}
	}
	r.From = max(r.From, 1) // one from before versions
	if err := c.keepVersionFloor(ctx); err != nil {
		return r, err
	}
	if err := c.moveDeliveryTo(ctx, claim, *of, state, raw, &r); err != nil {
		return r, c.refuseWorkflow(ctx, &r, err, true)
	}
	c.log.InfoContext(ctx, "delivery migrated: its dead letter is redriven as another version", "process", r.Process, "event", r.Event,
		"from", r.From, "to", r.To, "actor", r.Actor)
	return r, nil
}

func (c *Client) moveDeliveryTo(ctx context.Context, claim redriveClaim, d delivery, state deliveryState, raw []byte, r *WorkflowRecord) error {
	p := c.process(d.process)
	var evt struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(raw, &evt); err != nil {
		return err
	}
	settled := errors.New("another attempt has settled the delivery, or it was dismissed: nothing is left to run at another version")
	switch {
	case state.over():
		return settled
	case !operationPlanKey(r.Actor):
		return errors.New("it needs an actor (loom.WithMeta)")
	case !operationPlanKey(r.Reason):
		return errors.New("it needs a reason")
	case p == nil:
		return fmt.Errorf("this build has no process %s", d.process)
	case r.From == r.To:
		return fmt.Errorf("the delivery is at version %d already: redrive it as it is", r.To)
	}
	at := p.reactionAt(r.To)
	if at == nil {
		return fmt.Errorf("this build carries %s at %v, not at %d", d.process, p.carriedReactions(), r.To)
	}
	if !contains(at.Events, evt.Type) {
		return fmt.Errorf("%s at version %d does not react to %s", d.process, r.To, evt.Type)
	}

	if !state.kept {
		// An attempt without versions may be under way: a row at its version, before
		// the move, is what it can find and lock.
		a, err := c.pinDelivery(ctx, d, r.From, claim.claimed)
		if settledDelivery(err) != nil {
			return settled
		}
		if err != nil {
			return err
		}
		if a.version != r.From {
			return fmt.Errorf("the delivery is at version %d by now: look at it again", a.version)
		}
	}
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	// This first, also if the delivery had a row before: a redrive that failed can have left
	// it since an attempt without versions asked, whose transaction is open still. What is read
	// from here on has all that such an attempt did, its receipt too, and nothing is added.
	if err := c.waitForUnversioned(ctx, tx); err != nil {
		return err
	}
	// The row next: it waits for a call or a dispatch that another attempt just
	// claims, and from then on every other attempt has lost. So what the effects say
	// next is all that was done at the old version.
	// The letter has to be this redrive's still, which locks it.
	owns, held := claim.claimed(6)
	tag, err := tx.Exec(ctx, `UPDATE loom_delivery_versions SET version=$4 WHERE service=$1 AND process=$2 AND event_key=$3 AND version=$5 AND `+owns,
		append([]any{c.reg.Service, d.process, d.key(), r.To, r.From}, held...)...)
	if err != nil {
		return err
	}
	now, err := c.deliveryState(ctx, tx, d)
	if err != nil {
		return err
	}
	if now.over() {
		return settled
	}
	if tag.RowsAffected() == 0 {
		if now.kept && now.version == r.From {
			return fmt.Errorf("%w: another one may have the letter by now", errRedriveLost)
		}
		return fmt.Errorf("the delivery is at version %d by now: look at it again", now.version)
	}
	var open bool
	var under string
	var until time.Time
	err = tx.QueryRow(ctx, `SELECT attempt, alive_until FROM loom_delivery_attempts WHERE service=$1 AND process=$2 AND event_key=$3 AND alive_until > now()
		ORDER BY CASE WHEN attempt=$4 THEN 1 ELSE 0 END, alive_until DESC LIMIT 1`,
		c.reg.Service, d.process, d.key(), unlistedAttempt).Scan(&under, &until)
	if err != nil && !errors.Is(err, ErrNoRows) {
		return err
	}
	open = err == nil && under != unlistedAttempt
	rows, err := tx.Query(ctx, `SELECT key, status, attempts,
			CASE WHEN ended IS NULL THEN started_at > (SELECT parked_at FROM loom_dead_letters WHERE service=$1 AND id=$3) ELSE ended <> attempts END
				AND started_at > now() - $4::bigint * interval '1 microsecond'
		FROM loom_effects WHERE service=$1 AND scope=$2 ORDER BY key FOR UPDATE`, c.reg.Service, d.scope(), claim.id, c.attemptLease.Microseconds())
	if err != nil {
		return err
	}
	effects, err := collectRows(rows, func(row ScanRow) (o OpenItem, err error) {
		var goesOn bool // or an older Loom made the call after the letter was parked
		err = row.Scan(&o.Name, &o.Status, &o.Attempt, &goesOn)
		open = open || goesOn
		return o, err
	})
	if err != nil {
		return err
	}
	r.Before = &WorkflowOpen{Effects: effects}
	var doubt []string
	for _, e := range effects {
		// Whatever is not known to have happened, or not to have, is in doubt.
		if !slices.Contains([]string{"done", "failed"}, e.Status) {
			doubt = append(doubt, fmt.Sprintf("%q", e.Name))
		}
	}
	if len(doubt) > 0 {
		return fmt.Errorf("effect %s is in doubt, and version %d may not find it: resolve it first (ResolveEffect)", strings.Join(doubt, ", "), r.To)
	}
	if open {
		// If both went on, both versions would act.
		return fmt.Errorf("an attempt at version %d has made a call or a dispatch, and has not ended: wait for it. If its process has died, that counts for %v more at most", r.From, c.attemptLease)
	}
	if under == unlistedAttempt {
		return fmt.Errorf("another leader, without versions, may still be at the event and have dispatched without a record: try again after %s",
			until.UTC().Format(time.RFC3339))
	}
	// The effects of a delivery all have its version, for a fork of it.
	if _, err := tx.Exec(ctx, `UPDATE loom_effects SET definition_version=$3 WHERE service=$1 AND scope=$2`,
		c.reg.Service, d.scope(), r.To); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE loom_dead_letters SET envelope=$3 WHERE service=$1 AND id=$2`,
		c.reg.Service, claim.id, markDelivery(raw, r.To)); err != nil {
		return err
	}
	// What the letter says of a version without a handler is no longer so.
	if _, err := tx.Exec(ctx, `UPDATE loom_dead_letters SET error=$3, workflow_failure=NULL
		WHERE service=$1 AND id=$2 AND workflow_failure->>'code'=$4`,
		c.reg.Service, claim.id, fmt.Sprintf("loom: moved from version %d to %d, and not redriven with success since", r.From, r.To), NoWorkflowHandler); err != nil {
		return err
	}
	if err := c.writeWorkflowRecord(ctx, tx, *r); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
