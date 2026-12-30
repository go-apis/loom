package loom

import (
	"context"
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
// The checkpoint is written after each event the process subscribes to;
// the events it does not are passed in memory and written at most every
// Config.CheckpointEvery (runner_checkpoint.go, skip.go).
// Steps only while this instance leads the service's processes (see
// election.go): one instance reacts at a time, and the reaction runs on
// no pinned connection — a process may be a long external call.
// A process that Config.ProcessConcurrency names steps through a
// processFlight instead (process_flight.go).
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
				finished := c.handling(ctx, runner, evt.GlobalSeq)
				err := c.deliverLocal(ctx, runner, p, evt)
				finished(err == nil)
				return err
			},
			// an applied event is written at once, from where the runner
			// last left the row
			save: func(ctx context.Context, seq int64) (bool, error) {
				return c.persist(ctx, c.db, pos, seq)
			},
			// a run of events the process does not subscribe to moves
			// the position in memory, however long it is
			pass: func(ctx context.Context, _, to int64) (bool, error) {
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

// deliverLocal hands a process one event of its own service's log: nil once
// it was reacted to, parked, or left to a durable retry.
func (c *Client) deliverLocal(ctx context.Context, runner string, p *ReactorDef, evt *Event) error {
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
		return c.exhausted(ctx, runner, p, decoded, err, attempts)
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

		evt, err := c.eventFromEnvelope(env)
		if err != nil {
			c.log.ErrorContext(ctx, "undecodable foreign event", "process", p.Name, "type", env.Type, "error", err)
			return c.park(ctx, "process:"+p.Name, &Event{Type: env.Type, Service: env.Service, GlobalSeq: env.GlobalSeq}, err)
		}

		key := fmt.Sprintf("%s:%d", env.Service, env.GlobalSeq)
		done, err := c.alreadyProcessed(ctx, p.Name, key)
		if err != nil {
			return err
		}
		if done {
			c.tel.count(ctx, c.tel.dedupHits, 1, attribute.String("loom.process", p.Name))
			return nil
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
			return c.exhausted(ctx, "process:"+p.Name, p, evt, err, attempts)
		}
		if err := c.retireEffects(ctx, c.db, es); err != nil {
			return err
		}
		return c.markProcessed(ctx, p.Name, key)
	})
}

func (c *Client) eventFromEnvelope(env *Envelope) (*Event, error) {
	payload, err := c.decode(env.Type, env.SchemaVersion, env.Data)
	if err != nil {
		return nil, err
	}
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
		Data:          payload,
	}
	if id, err := uuid.Parse(env.AggregateID); err == nil {
		evt.AggregateID = id
	}
	return evt, nil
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
