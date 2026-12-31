package loom

import (
	"context"
	"fmt"

	"github.com/google/uuid"
)

// An inbox shared by all local projections. One source delivery gets one
// local sequence, no matter how many projections fold it. This name cannot
// collide with a process identifier in the schema.
const ProjectionInbox = "loom-projections"

func (c *Client) subscribeProjectionInbox(lifetime context.Context, ready <-chan struct{}) error {
	sources := make(map[string]*EventDef)
	for _, p := range c.reg.Projections {
		for _, name := range p.Events {
			if d := c.reg.eventDef(name); d != nil && d.Service != "" {
				sources[name] = d
			}
		}
	}
	if len(sources) == 0 {
		return nil
	}
	return c.bus.Subscribe(lifetime, c.reg.Service+"."+ProjectionInbox, func(ctx context.Context, env *Envelope) error {
		if err := lifetime.Err(); err != nil {
			return err
		}
		select {
		case <-ready:
		default:
			return ErrSuperseded
		}
		if !c.work.enter() {
			return ErrSuperseded // closing: another instance takes it
		}
		defer c.work.leave()
		if !c.newest() {
			return ErrSuperseded
		}
		def := sources[env.Type]
		if def == nil || def.Service != env.Service {
			return nil
		}
		return c.ingestProjection(ctx, def, env)
	})
}

// Acknowledge only after the receipt and the encrypted log row commit
// together. Use the local order of receipt, not the source's GlobalSeq,
// for all projection checkpoints. Never dispatch policies or republish.
func (c *Client) ingestProjection(ctx context.Context, def *EventDef, env *Envelope) error {
	key := fmt.Sprintf("%s:%d", env.Service, env.GlobalSeq)
	if done, err := c.alreadyProcessed(ctx, ProjectionInbox, key); err != nil || done {
		return err
	}
	evt, err := c.eventFromEnvelope(env)
	if err != nil {
		return err
	}
	if env.GlobalSeq == 0 || evt.AggregateID == uuid.Nil || evt.AggregateType == "" || evt.Version < 1 || evt.At.IsZero() {
		return fmt.Errorf("loom: incomplete projection event %s from %s", env.Type, env.Service)
	}
	// Keep the source id and namespace for EntityID and key management,
	// but separate remote streams from local aggregates of the same name.
	evt.AggregateType = "@" + env.Service + "/" + evt.AggregateType
	evt.Service = c.reg.Service
	evt.SchemaVersion = def.SchemaVersion // eventFromEnvelope already upcast
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if claimed, err := c.claimReceipt(ctx, tx, ProjectionInbox, key); err != nil || !claimed {
		return err
	}
	if err := c.appendEvents(ctx, tx, []*Event{evt}); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	c.broadcastLog()
	c.notifyLog()
	return nil
}
