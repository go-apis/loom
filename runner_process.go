package loom

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
)

// splitSubscriptions are the events that a reaction of any version is for. The
// current version alone reacts to a new delivery, so of an event that only
// another one subscribes to, what is under way is all that runs.
func (c *Client) splitSubscriptions(p *ReactorDef) (local, foreign []string) {
	return c.splitEvents(p.allEvents())
}

func (c *Client) splitEvents(events []string) (local, foreign []string) {
	for _, name := range events {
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
func (c *Client) processStep(p *ReactorDef, local []string, pos *runnerPos) func(ctx context.Context) (int, error) {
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
		if err := c.resumeDeliveries(ctx); err != nil {
			pos.forget()
			return 0, err
		}
		if pos.known && pos.exists {
			if err := c.dropDismissed(ctx, p.Name, pos.persisted); err != nil {
				return 0, err
			}
		}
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
		if err := c.resumeForks(ctx, events); err != nil {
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
		var finished *delivery // the one handled last, if its version is recorded
		n, err = processWalk{
			subscribed: local,
			leading:    func() bool { return c.leading() && c.newest() },
			handle: func(ctx context.Context, evt *Event) error {
				finished = nil
				d := delivery{process: p.Name, service: evt.Service, seq: evt.GlobalSeq}
				open, known := c.deliveries.find(d)
				if open.parked || !known && p.onlyCarried(evt.Type) {
					return nil // its dead letter has or had it, or only another version reacts to it
				}
				end, ok, err := c.reactionShare(ctx)
				if err != nil {
					return err
				}
				if !ok {
					return errProcessGone
				}
				defer end()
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
				at, version, err := c.beginDelivery(ctx, p, d, open.version)
				if err != nil {
					return err
				}
				if version == dismissedDelivery && p.Version > 0 {
					finished = &d
					return nil
				}
				if at == nil {
					return c.holdDeliveryNow(ctx, d, version, c.undecodedEnvelope(ctx, evt), 0)
				}
				if attempts, err := c.reactWithRetry(ctx, at, decoded, processRetries); err != nil {
					return c.exhausted(ctx, runner, at, decoded, err, attempts)
				}
				if version > 0 {
					finished = &d
				}
				return nil
			},
			// an applied event is written at once, from where the runner
			// last left the row
			save: func(ctx context.Context, seq int64) (bool, error) {
				if finished != nil {
					return c.finishLogged(ctx, pos, *finished)
				}
				return c.persist(ctx, c.db, pos, seq)
			},
			// a run of events the process does not subscribe to moves
			// the position in memory, however long it is
			pass: func(ctx context.Context, _, to int64) (bool, error) {
				return c.passed(ctx, pos, to)
			},
			ahead: func(ctx context.Context, after int64) (int64, error) {
				return c.ignoredBeforeFork(ctx, c.db, after, local)
			},
		}.walk(ctx, pos.seq, events, len(events) == logBatch)
		if err != nil {
			pos.forget()
		}
		if errors.Is(err, errProcessGone) {
			return 0, nil // a follower or stale generation, as above
		}
		return n, err
	}
}

// errProcessGone ends a walk before an event that this instance waited too long
// to react to: the process is another one's by now.
var errProcessGone = errors.New("loom: the process went to another instance")

// reactWithRetry counts reaction attempts that can proceed. A reaction
// blocked by a live submission lease can resume without spending one.
func (c *Client) reactWithRetry(ctx context.Context, p *ReactorDef, evt *Event, limit int) (int, error) {
	var err error
	for attempt := 0; attempt < limit; attempt++ {
		if err := ctx.Err(); err != nil {
			return attempt, err
		}
		err = c.react(ctx, p, evt)
		if _, pending := submissionRetryAt(err); pending && !IsPersistent(err) {
			return attempt, err
		}
		// These responses have already determined the next useful action.
		var lookup *effectLookupUncertain
		_, classified := workflowRetryAt(err)
		if classified || err == nil || attempt+1 == limit || IsNotYet(err) || IsPersistent(err) || errors.As(err, &lookup) || c.refusedCall(err) {
			return attempt + 1, err
		}
		if err := c.pauseRetry(ctx, attempt); err != nil {
			return attempt + 1, err
		}
	}
	return limit, err
}

// pauseRetry waits between immediate attempts. A replay does not: nothing
// outside changes for it.
func (c *Client) pauseRetry(ctx context.Context, attempt int) error {
	if c.isolated != nil {
		return ctx.Err()
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(time.Duration(attempt+1) * 100 * time.Millisecond):
		return nil
	}
}

func (c *Client) react(ctx context.Context, p *ReactorDef, evt *Event) error {
	ctx = withReader(ctx, c)
	ctx = withEffectScope(ctx, c, p, evt)
	cmds, err := p.React(ctx, evt)
	if es, _ := ctx.Value(effectScopeKey{}).(*effectScope); es != nil && es.refused != nil {
		return es.refused // a replay goes no further than the call it refused
	}
	if err != nil {
		return err
	}
	if len(cmds) == 0 {
		return nil
	}
	ctx = WithMeta(ctx, Metadata{
		CorrelationID: evt.Meta.CorrelationID,
		CausationID:   fmt.Sprintf("evt:%s:%d", evt.Service, evt.GlobalSeq),
		Actor:         evt.Meta.Actor,
	})
	return c.Dispatch(ctx, cmds...)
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
		ctx, leave, err := c.enter(ctx, "subscription:"+p.Name)
		if err != nil {
			return err
		}
		defer leave()
		if ready != nil {
			select {
			case <-ready:
			default:
				return ErrSuperseded
			}
		}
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
		// An event that the current version does not react to may still be one
		// that a delivery of another version is under way for.
		current := contains(foreign, env.Type) && !p.onlyCarried(env.Type)
		if !current && (env.Service == c.reg.Service || p.Version == 0 && !c.deliveries.mayBeForeign(p.Name)) {
			return nil // not ours; other services' events share the bus
		}
		d := delivery{process: p.Name, service: env.Service, seq: env.GlobalSeq}
		var stored foreignDelivery
		if !current {
			if stored, err = c.foreignDelivery(ctx, p, d); err != nil || stored.done || stored.version == 0 && !stored.traced {
				return err
			}
		}
		// join the trace of the dispatch that published this event
		ctx, end := c.tel.span(extractTrace(ctx, env), "loom.consume",
			append(metaAttrs(env.Meta),
				attribute.String("loom.process", p.Name), attribute.String("loom.event", env.Type),
				attribute.String("loom.source", env.Service), attribute.Int64("loom.global_seq", env.GlobalSeq))...)
		defer func() { end(retErr) }()

		// before it is decoded: one that never could be is handled once its
		// dead letter is dismissed, and must not park again
		if current {
			if stored, err = c.foreignDelivery(ctx, p, d); err != nil {
				return err
			}
		}
		if stored.done {
			c.tel.count(ctx, c.tel.dedupHits, 1, attribute.String("loom.process", p.Name))
			return nil
		}

		evt, undecodable := c.eventFromEnvelope(env)
		bare := &Event{Type: env.Type, Service: env.Service, GlobalSeq: env.GlobalSeq}
		begins := stored.version
		if begins == 0 && stored.traced {
			begins = 1
		}
		owned := c.retryPending
		if begins > 0 {
			owned = c.retryArmed // also if this build has nothing that arms one
		}
		if pending, err := owned(ctx, p, bare); err != nil || pending {
			return err // a durable retry owns it, and marks it processed
		}
		// The version comes before the decoding too: its dead letter is one of
		// this version, and not one from before versions.
		at, version, err := c.beginDelivery(ctx, p, d, begins)
		if err != nil {
			return err
		}
		if at == nil {
			// published events have no @pii fields to seal
			held := bareEvent(env)
			held.Data = env.Data
			return c.holdDeliveryNow(ctx, d, version, c.sealedEnvelope(ctx, c.db, held), 0)
		}
		if undecodable != nil {
			c.log.ErrorContext(ctx, "undecodable foreign event", "process", p.Name, "type", env.Type, "error", undecodable)
			return c.parkOn(ctx, c.db, "process:"+p.Name, bare, undecodable, processRetries, version)
		}
		if attempts, err := c.reactWithRetry(ctx, at, evt, processRetries); err != nil {
			return c.exhausted(ctx, "process:"+p.Name, at, evt, err, attempts)
		}
		return c.finishForeign(ctx, d, version > 0)
	})
}

func (c *Client) eventFromEnvelope(env *Envelope) (*Event, error) {
	payload, err := c.decode(env.Type, env.SchemaVersion, env.Data)
	if err != nil {
		return nil, err
	}
	evt := bareEvent(env)
	evt.Data = payload
	return evt, nil
}

// bareEvent is the event of an envelope without its payload.
func bareEvent(env *Envelope) *Event {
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
