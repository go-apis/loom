package loom

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
)

func (c *Client) splitSubscriptions(p *ReactorDef) (local, foreign []string) {
	for _, name := range p.Events {
		def := c.reg.eventDef(name)
		if def != nil && def.Service != "" {
			foreign = append(foreign, name)
		} else {
			local = append(local, name)
		}
	}
	return local, foreign
}

// processStep runs a local-event process from the log: react, dispatch (its
// own unit of work), advance the checkpoint. Failures retry, then park the
// event to dead letters or re-arm it as a durable timer (for @retry or an
// active submission lease, see retry.go) and move on.
// The checkpoint is written after each event the process subscribes to, and
// for one that is parked in the transaction that does it (settle);
// the events it does not are passed in memory and written at most every
// Config.CheckpointEvery (runner_checkpoint.go, skip.go).
// Steps only while this instance leads the service's processes (see
// election.go): one instance reacts at a time, and the reaction runs on
// no pinned connection — a process may be a long external call.
// A process that Config.ProcessConcurrency names steps through a
// processFlight instead (process_flight.go). One that was named before may
// find events past its checkpoint that are finished: it passes them over.
func (c *Client) processStep(p *ReactorDef, local []string, pos *runnerPos) func(ctx context.Context) (int, error) {
	if slots := c.processSlots[p.Name]; slots != nil {
		return c.newProcessFlight(p, local, pos, slots).step
	}
	runner := "process:" + p.Name
	return func(ctx context.Context) (n int, retErr error) {
		// counted before the lease is read: a leader yielding the lease
		// clears it, then waits for what was counted (election.go)
		c.procSteps.Add(1)
		defer c.procSteps.Add(-1)
		pos.mu.Lock()
		defer pos.mu.Unlock()
		if !c.leading() || !c.newest() {
			pos.forget()
			return 0, nil // a follower or stale generation: leave the checkpoint
		}
		pos.begin()
		if ok, err := c.lookCheckpoint(ctx, pos, false); !ok || err != nil {
			return 0, err
		}
		events, err := c.readEvents(ctx, c.db, pos.seq, logBatch)
		if err != nil {
			pos.forget()
			return 0, err
		}
		if len(events) == 0 {
			return 0, c.idle(ctx, pos)
		}
		if err := c.lookAhead(ctx, pos); err != nil {
			pos.forget()
			return 0, err
		}
		ctx, end := c.tel.span(ctx, "loom.process.step",
			attribute.String("loom.runner", runner), attribute.Int("loom.events", len(events)))
		start := nowUTC()
		defer func() {
			end(retErr)
			c.tel.step(ctx, runner, len(events), start, retErr)
		}()
		n, err = processWalk{
			subscribed: local,
			leading:    func() bool { return c.leading() && c.newest() },
			handle: func(ctx context.Context, evt *Event) error {
				if pos.past.finished(instanceKey{evt.Namespace, evt.AggregateType, evt.AggregateID}, evt.GlobalSeq) {
					return nil
				}
				finished := c.handling(ctx, runner, evt.GlobalSeq)
				err := c.deliverLocal(ctx, runner, p, evt, c.settleAt(pos, evt.GlobalSeq), c.inTx)
				finished(err == nil)
				if errors.Is(err, errCheckpointMoved) {
					return nil // save ends the step, and the next one reads again
				}
				return err
			},
			// an applied event is written at once, from where the runner
			// last left the row, unless its failure was settled with it
			save: func(ctx context.Context, seq int64) (bool, error) {
				if !pos.known || pos.persisted == seq {
					return pos.known, nil
				}
				return c.persistProcess(ctx, pos, seq, nil)
			},
			// a run of events the process does not subscribe to moves
			// the position in memory, however long it is. The flusher
			// does not know what is kept past the row
			pass: func(ctx context.Context, _, to int64) (bool, error) {
				if pos.ahead != "" {
					return c.persistProcess(ctx, pos, to, nil)
				}
				return c.passed(ctx, pos, to)
			},
			ahead: func(ctx context.Context, after int64) (int64, error) {
				return c.ignoredAhead(ctx, c.db, after, local)
			},
		}.walk(ctx, pos.seq, events, len(events) == logBatch)
		if err != nil {
			pos.forget()
		}
		return n, err
	}
}

// settle commits what a delivery's failure came to, which record writes. For a
// dead letter that is in one transaction with the progress that keeps the event
// from being delivered again: a checkpoint, or a foreign event's receipt. So
// whoever comes after a crash finds both or neither. When that progress is not
// this delivery's to make, record is not committed either. A durable retry needs
// no such care: its row is what a repeated delivery finds (retryPending).
type settle func(ctx context.Context, record func(Tx) error) error

// errCheckpointMoved is a settle that found the checkpoint moved under the
// delivery: nothing was written, and the runner has to read the row again.
var errCheckpointMoved = errors.New("loom: the checkpoint moved during the delivery")

// settleAt settles an event by moving the checkpoint to it from where the
// runner last left the row. The caller holds pos.mu.
func (c *Client) settleAt(pos *runnerPos, seq int64) settle {
	return func(ctx context.Context, record func(Tx) error) error {
		moved, err := c.persistProcess(ctx, pos, seq, record)
		if err == nil && !moved {
			return errCheckpointMoved
		}
		return err
	}
}

// settleReceipt settles a foreign event by claiming its receipts (receiptKeys).
// One that was claimed already is settled: this delivery's failure adds nothing
// to it.
func (c *Client) settleReceipt(process string, keys ...string) settle {
	return func(ctx context.Context, record func(Tx) error) error {
		err := c.inTx(ctx, func(tx Tx) error {
			for _, key := range keys {
				claimed, err := c.claimReceipt(ctx, tx, process, key)
				if err != nil {
					return err
				}
				if !claimed {
					return errReceiptTaken
				}
			}
			return record(tx)
		})
		if errors.Is(err, errReceiptTaken) {
			c.tel.count(ctx, c.tel.dedupHits, 1, attribute.String("loom.process", process))
			return nil
		}
		return err
	}
}

var errReceiptTaken = errors.New("loom: another delivery settled the event")

// deliverLocal hands a process one event of its own service's log: nil once
// it was reacted to, parked by park, or left to a durable retry by arm.
func (c *Client) deliverLocal(ctx context.Context, runner string, p *ReactorDef, evt *Event, park, arm settle) error {
	// same as the projection: decode this process's own types
	// only, and into a copy of the shared event
	decoded, err := c.decodeEvent(evt)
	if err != nil {
		return err
	}
	// a durable retry already owns this event: the
	// redelivery converges on it rather than reacting twice
	pending, err := c.retryPending(ctx, p, decoded)
	if err != nil || pending {
		return err
	}
	es, attempts, err := c.reactWithRetry(ctx, p, decoded, processRetries)
	if err != nil {
		return c.exhausted(ctx, runner, p, decoded, err, attempts, park, arm)
	}
	return c.retireEffects(ctx, c.db, es)
}

// reactWithRetry counts reaction attempts that can proceed. A reaction
// blocked by a live submission lease can resume without spending one. It
// answers the effect scope of the last one: a caller that records a
// successful delivery passes it to retireEffects.
func (c *Client) reactWithRetry(ctx context.Context, p *ReactorDef, evt *Event, limit int) (es *effectScope, attempts int, err error) {
	for attempt := 0; attempt < limit; attempt++ {
		if err := ctx.Err(); err != nil {
			return es, attempt, err
		}
		es, err = c.react(ctx, p, evt)
		if _, pending := submissionRetryAt(err); pending && !IsPersistent(err) {
			return es, attempt, err
		}
		// These responses have already determined the next useful action.
		var lookup *effectLookupUncertain
		_, classified := workflowRetryAt(err)
		if classified || err == nil || attempt+1 == limit || IsNotYet(err) || IsPersistent(err) || errors.As(err, &lookup) {
			return es, attempt + 1, err
		}
		if err := c.pauseRetry(ctx, attempt); err != nil {
			return es, attempt + 1, err
		}
	}
	return es, limit, err
}

// pauseRetry waits after a failed immediate attempt, the first being 0. A
// stepped client goes straight to the next one: its caller moves the time.
func (c *Client) pauseRetry(ctx context.Context, attempt int) error {
	if c.stepped {
		return ctx.Err()
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(time.Duration(attempt+1) * 100 * time.Millisecond):
		return nil
	}
}

func (c *Client) react(ctx context.Context, p *ReactorDef, evt *Event) (*effectScope, error) {
	ctx, es := newEffectScope(withReader(ctx, c), c, p, evt)
	cmds, err := p.React(ctx, evt)
	if err != nil || len(cmds) == 0 {
		return es, err
	}
	ctx = WithMeta(ctx, Metadata{
		CorrelationID: evt.Meta.CorrelationID,
		CausationID:   fmt.Sprintf("evt:%s:%d", evt.Service, evt.GlobalSeq),
		Actor:         evt.Meta.Actor,
	})
	return es, c.Dispatch(ctx, cmds...)
}

// subscribeForeign consumes foreign events off the bus for one process:
// dedup, react with retries, park or durably retry on exhaustion.
func (c *Client) subscribeForeign(ctx context.Context, p *ReactorDef, foreign []string) error {
	return c.subscribeForeignWhenReady(ctx, p, foreign, nil)
}

func (c *Client) subscribeForeignWhenReady(ctx context.Context, p *ReactorDef, foreign []string, ready <-chan struct{}) error {
	group := c.reg.Service + "." + p.Name
	lifetime := ctx
	return c.bus.Subscribe(ctx, group, func(ctx context.Context, env *Envelope) (retErr error) {
		if err := lifetime.Err(); err != nil {
			return err
		}
		if ready != nil {
			select {
			case <-ready:
			default:
				return ErrSuperseded
			}
		}
		if !c.work.enter() {
			return ErrSuperseded // closing: another instance takes it
		}
		defer c.work.leave()
		// The transport owns the active delivery's context and bounded drain.
		// Cancelling Start refuses new deliveries, not the bookkeeping of one
		// already in flight (especially markProcessed after Dispatch commits).
		// an older build hands the event back before it looks at it: it
		// would ack a type only the newer build subscribes to as not
		// its own, park one it cannot decode, or react with old code.
		// The bus redelivers, and an instance of the newest build takes
		// it (instances.go)
		if !c.newest() {
			return ErrSuperseded
		}
		if !contains(foreign, env.Type) {
			return nil // not ours; other services' events share the bus
		}
		// join the trace of the dispatch that published this event
		ctx, end := c.tel.span(extractTrace(ctx, env), "loom.consume",
			append(metaAttrs(env.Meta),
				attribute.String("loom.process", p.Name), attribute.String("loom.event", env.Type),
				attribute.String("loom.source", env.Service), attribute.Int64("loom.global_seq", env.GlobalSeq))...)
		defer func() { end(retErr) }()

		keys := receiptKeys(env)
		evt, undecodable := c.eventFromEnvelope(env)
		if undecodable != nil {
			c.log.ErrorContext(ctx, "undecodable foreign event", "process", p.Name, "type", env.Type, "error", undecodable)
			evt = envelopeEvent(env)
			keys = keys[:1]
		}
		for _, key := range keys {
			done, err := c.alreadyProcessed(ctx, p.Name, key)
			if err != nil {
				return err
			}
			if done {
				c.tel.count(ctx, c.tel.dedupHits, 1, attribute.String("loom.process", p.Name))
				return nil
			}
		}
		if undecodable != nil {
			// a retry that an instance able to decode it armed owns it too
			if env.GlobalSeq != 0 {
				if pending, err := c.retryPending(ctx, p, evt); err != nil || pending {
					return err
				}
			}
			return c.settleReceipt(p.Name, keys...)(ctx, func(tx Tx) error {
				return c.parkUndecoded(ctx, tx, "process:"+p.Name, evt, env.Data, undecodable)
			})
		}
		if pending, err := c.retryPending(ctx, p, evt); err != nil || pending {
			return err // a durable retry owns it, and marks it processed
		}
		slots := c.processSlots[p.Name]
		if err := slots.take(ctx); err != nil {
			return err
		}
		defer slots.give()
		es, attempts, err := c.reactWithRetry(ctx, p, evt, processRetries)
		if err != nil {
			// a durable retry marks it processed once it is done, and
			// claims what else it goes by at once
			return c.exhausted(ctx, "process:"+p.Name, p, evt, err, attempts,
				c.settleReceipt(p.Name, keys...), c.settleReceipt(p.Name, keys[:len(keys)-1]...))
		}
		if err := c.retireEffects(ctx, c.db, es); err != nil {
			return err
		}
		for _, key := range keys {
			if err := c.markProcessed(ctx, p.Name, key); err != nil {
				return err
			}
		}
		return nil
	})
}

func (c *Client) eventFromEnvelope(env *Envelope) (*Event, error) {
	payload, err := c.decode(env.Type, env.SchemaVersion, env.Data)
	if err != nil {
		return nil, err
	}
	evt := envelopeEvent(env)
	evt.Data = payload
	return evt, nil
}

// envelopeEvent is an envelope's event without the payload.
func envelopeEvent(env *Envelope) *Event {
	at, _ := time.Parse(time.RFC3339Nano, env.At)
	evt := &Event{
		Service:       env.Service,
		Namespace:     env.Namespace,
		AggregateType: env.AggregateType,
		Version:       env.Version,
		GlobalSeq:     env.GlobalSeq,
		Type:          env.Type,
		SchemaVersion: env.SchemaVersion,
		At:            at,
		Meta:          env.Meta,
	}
	if id, err := uuid.Parse(env.AggregateID); err == nil {
		evt.AggregateID = id
	}
	return evt
}

func (c *Client) alreadyProcessed(ctx context.Context, process, key string) (bool, error) {
	// One snapshot: compaction replaces a key and sets its bit atomically.
	source, block, mask := receiptBit(key)
	var one int
	err := c.db.QueryRow(ctx, `
 SELECT 1 FROM loom_dedup WHERE service=$1 AND process=$2 AND event_key=$3
 UNION ALL SELECT 1 FROM loom_dedup_blocks WHERE service=$1 AND process=$2 AND source=$4 AND block=$5 AND (mask & $6::bigint)<>0 LIMIT 1`,
		c.reg.Service, process, key, source, block, mask).Scan(&one)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, ErrNoRows) {
		return false, nil
	}
	return false, err
}

func (c *Client) markProcessed(ctx context.Context, process, key string) error {
	return c.markProcessedOn(ctx, c.db, process, key)
}

// markProcessedOn is markProcessed on a given connection or transaction.
func (c *Client) markProcessedOn(ctx context.Context, q executor, process, key string) error {
	_, err := q.Exec(ctx, `
		INSERT INTO loom_dedup (service, process, event_key) VALUES ($1,$2,$3)
		ON CONFLICT DO NOTHING`,
		c.reg.Service, process, key)
	return err
}

// receiptKeys are what a process's receipts of a foreign event go by: the
// event's sequence, or for one that came without, its content first and then
// the "{service}:0" that all of those from a service share. A build that can
// decode the event keeps every key, and one that cannot only the first, so that
// what the one has settled the other does not take up again.
func receiptKeys(env *Envelope) []string {
	key := fmt.Sprintf("%s:%d", env.Service, env.GlobalSeq)
	if env.GlobalSeq == 0 {
		return []string{contentKey(env), key}
	}
	return []string{key}
}

// contentKey is the receipt key of a foreign event that came without a
// sequence: only what is in it tells it from another. The trace is left out,
// which is of the publishing and not of the event.
func contentKey(env *Envelope) string {
	head := *env
	head.Trace, head.Data = nil, nil // Data need not be JSON
	raw, _ := json.Marshal(head)
	return fmt.Sprintf("%s:%d:%x", env.Service, env.GlobalSeq, sha256.Sum256(append(raw, env.Data...)))
}

// claimReceipt is markProcessedOn for a caller whose transaction is to happen
// once: false when the event was marked before, and the transaction must not
// write what it came to again.
func (c *Client) claimReceipt(ctx context.Context, tx Tx, process, key string) (bool, error) {
	tag, err := tx.Exec(ctx, `INSERT INTO loom_dedup (service, process, event_key) VALUES ($1,$2,$3) ON CONFLICT DO NOTHING`, c.reg.Service, process, key)
	if err != nil || tag.RowsAffected() == 0 {
		return false, err
	}
	// A concurrent winner could have committed AND been compacted
	// between the fast check and our INSERT. The unique key now belongs
	// to this transaction: no compactor can move our uncommitted receipt.
	// Check the permanent guard with a fresh snapshot.
	source, block, mask := receiptBit(key)
	if mask == 0 {
		return true, nil
	}
	var compacted bool
	err = tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM loom_dedup_blocks
 WHERE service=$1 AND process=$2 AND source=$3 AND block=$4 AND (mask & $5::bigint)<>0)`, c.reg.Service, process, source, block, mask).Scan(&compacted)
	return err == nil && !compacted, err
}
