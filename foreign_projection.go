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

// anothersStream begins the aggregate type of each event of another service in the log. No name in a schema does.
const anothersStream = "@"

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
		ctx, leave, err := c.enter(ctx, "subscription:projections")
		if err != nil {
			return err
		}
		defer leave()
		select {
		case <-ready:
		default:
			return ErrSuperseded
		}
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
	evt, err := c.eventFromEnvelope(ctx, env)
	if err != nil {
		return err
	}
	if env.GlobalSeq == 0 || evt.AggregateID == uuid.Nil || evt.AggregateType == "" || evt.Version < 1 || evt.At.IsZero() {
		return fmt.Errorf("loom: incomplete projection event %s from %s", env.Type, env.Service)
	}
	// Keep the source id and namespace for EntityID and key management,
	// but separate remote streams from local aggregates of the same name.
	evt.AggregateType = anothersStream + env.Service + "/" + evt.AggregateType
	evt.Service = c.reg.Service
	evt.SchemaVersion = def.SchemaVersion // eventFromEnvelope already upcast
	ctx, floors := c.trackFloors(ctx)
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	tag, err := tx.Exec(ctx, `INSERT INTO loom_dedup(service,process,event_key) VALUES ($1,$2,$3) ON CONFLICT DO NOTHING`, c.reg.Service, ProjectionInbox, key)
	if err != nil || tag.RowsAffected() == 0 {
		return err
	}
	// A concurrent winner could have committed AND been compacted
	// between the fast check and our INSERT. The unique key now belongs
	// to this transaction: no compactor can move our uncommitted receipt.
	// Check the permanent guard with a fresh snapshot and roll back if set.
	source, block, mask := receiptBit(key)
	if mask != 0 {
		var compacted bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM loom_dedup_blocks
 WHERE service=$1 AND process=$2 AND source=$3 AND block=$4 AND (mask & $5::bigint)<>0)`, c.reg.Service, ProjectionInbox, source, block, mask).Scan(&compacted); err != nil || compacted {
			return err
		}
	}
	if err := c.appendEvents(ctx, tx, []*Event{evt}); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	c.floorsCommitted(floors)
	c.broadcastLog()
	c.notifyLog()
	return nil
}
