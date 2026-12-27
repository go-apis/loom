package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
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
// reason, no such version, or an effect in doubt (settle it with ResolveEffect
// first). A letter of a timer or of a ReplayProcess has no version, and one
// that is being redriven answers ErrDeadLetterRedriving, both unrecorded.
//
// If the record's Outcome is "done" the delivery is at the new version, also if
// the reaction then failed and an error is answered: the letter stays, and a
// plain redrive goes on at that version. **An effect that is done under a name
// that only the old version uses is not known to the new one.** The record's
// Before.Effects lists them.
func (c *Client) RedriveDeadLetterAs(ctx context.Context, id int64, req WorkflowRedrive) (record WorkflowRecord, err error) {
	err = c.redriveLetter(ctx, id, func(ctx context.Context, runner string, raw []byte) (err error) {
		record, err = c.moveDelivery(ctx, id, runner, raw, req)
		return err
	})
	return record, err
}

// moveDelivery changes the version of the delivery of a letter that the caller
// has claimed.
func (c *Client) moveDelivery(ctx context.Context, id int64, runner string, raw []byte, req WorkflowRedrive) (WorkflowRecord, error) {
	of := letterDelivery(runner, "", raw)
	if of == nil || of.replay {
		return WorkflowRecord{}, fmt.Errorf("%w: dead letter %d belongs to %s, which has no version", ErrWorkflowMigrationRefused, id, runner)
	}
	r := WorkflowRecord{Action: workflowMigrate, Outcome: workflowDone, Instance: envelopeInstance(raw), Process: of.process, Event: of.key(),
		To: req.To, Actor: MetaFrom(ctx).Actor, Reason: req.Reason, Release: c.release, Generation: max(c.gen.n, 0), At: c.workflowNow()}
	var err error
	if r.From, err = c.deliveryVersion(ctx, *of); err != nil {
		return r, err
	}
	if r.From == 0 {
		if r.From, err = c.startedAt(ctx, *of, of.parkedAt); err != nil {
			return r, err
		}
	}
	r.From = max(r.From, 1) // one from before versions
	if err := c.keepVersionFloor(ctx); err != nil {
		return r, err
	}
	if err := c.moveDeliveryTo(ctx, id, *of, raw, &r); err != nil {
		return r, c.refuseWorkflow(ctx, &r, err, true)
	}
	c.log.InfoContext(ctx, "delivery migrated: its dead letter is redriven as another version", "process", r.Process, "event", r.Event,
		"from", r.From, "to", r.To, "actor", r.Actor)
	return r, nil
}

func (c *Client) moveDeliveryTo(ctx context.Context, id int64, d delivery, raw []byte, r *WorkflowRecord) error {
	p := c.process(d.process)
	var evt struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(raw, &evt); err != nil {
		return err
	}
	switch {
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

	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	rows, err := tx.Query(ctx, `SELECT key, status, attempts FROM loom_effects WHERE service=$1 AND scope=$2 ORDER BY key`,
		c.reg.Service, "process:"+d.process+"/"+d.key())
	if err != nil {
		return err
	}
	effects, err := collectRows(rows, func(row ScanRow) (o OpenItem, err error) { return o, row.Scan(&o.Name, &o.Status, &o.Attempt) })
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
	if _, err := tx.Exec(ctx, `
		INSERT INTO loom_delivery_versions (service, process, event_key, version, began_at) VALUES ($1,$2,$3,$4,$5)
		ON CONFLICT (service, process, event_key) DO UPDATE SET version = EXCLUDED.version`,
		c.reg.Service, d.process, d.key(), r.To, r.At); err != nil {
		return err
	}
	// The effects of a delivery all have its version, for a fork of it.
	if _, err := tx.Exec(ctx, `UPDATE loom_effects SET definition_version=$3 WHERE service=$1 AND scope=$2`,
		c.reg.Service, "process:"+d.process+"/"+d.key(), r.To); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE loom_dead_letters SET envelope=$3 WHERE service=$1 AND id=$2`,
		c.reg.Service, id, markDelivery(raw, r.To)); err != nil {
		return err
	}
	// What the letter says of a version without a handler is no longer so.
	if _, err := tx.Exec(ctx, `UPDATE loom_dead_letters SET error=$3, workflow_failure=NULL
		WHERE service=$1 AND id=$2 AND workflow_failure->>'code'=$4`,
		c.reg.Service, id, fmt.Sprintf("loom: moved from version %d to %d, and not redriven with success since", r.From, r.To), NoWorkflowHandler); err != nil {
		return err
	}
	if err := c.writeWorkflowRecord(ctx, tx, *r); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
