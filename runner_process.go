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
	// The next event may have been tried before: this instance has just begun to
	// lead, or its last step could not write the checkpoint. Others: openDeliveries.triedBefore.
	again := true
	return func(ctx context.Context) (n int, retErr error) {
		// counted before the lease is read: a leader yielding the lease
		// clears it, then waits for what was counted (election.go)
		c.procSteps.Add(1)
		defer c.procSteps.Add(-1)
		pos.mu.Lock()
		defer pos.mu.Unlock()
		// The lead of this step is one term of the lease. If that was lost and taken again
		// meanwhile, another instance may have stepped.
		term := c.leader.term.Load()
		leads := func() bool { return c.leadsSince(term) }
		if !leads() {
			pos.forget()
			return 0, nil // a follower or stale generation: leave the checkpoint
		}
		pos.begin()
		again = again || !pos.known
		// Whatever may wait for a row that a command has locked is done with a share, as a
		// reaction is (pool_shares.go).
		if c.deliveries.unread(term, p.Name, pos) {
			ok, err := c.withShare(ctx, leads, func() error {
				if err := c.resumeDeliveries(ctx); err != nil || !pos.known || !pos.exists {
					return err
				}
				return c.dropDismissed(ctx, p.Name, pos.persisted)
			})
			if err != nil || !ok {
				pos.forget()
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
		if c.deliveries.newForks(events) {
			ok, err := c.withShare(ctx, leads, func() error { return c.resumeForks(ctx, events) })
			if err != nil || !ok {
				pos.forget()
				return 0, err
			}
		}
		ctx, end := c.tel.span(ctx, "loom.process.step",
			attribute.String("loom.runner", runner), attribute.Int("loom.events", len(events)))
		start := nowUTC()
		defer func() {
			end(retErr)
			c.tel.step(ctx, runner, len(events), start, retErr)
		}()
		var finished *attempt // at the one handled last, if there is a row of it
		share := func() {}    // that of the event under way, until its checkpoint is written
		defer func() { share() }()
		n, err = processWalk{
			subscribed: local,
			leading:    leads,
			handle: func(ctx context.Context, evt *Event) (err error) {
				// the span of the step is known to OnRunnerLag while it is under way (hooks.go)
				noted := c.handling(ctx, runner, evt.GlobalSeq)
				defer func() { noted(err == nil) }()
				finished = nil
				end, ok, err := c.reactionShare(ctx, leads)
				if err != nil {
					return err
				}
				if !ok {
					return errProcessGone
				}
				share = end
				d := delivery{process: p.Name, service: evt.Service, seq: evt.GlobalSeq}
				open, known := c.deliveries.find(d)
				if open.parked || (!known || open.waits) && p.onlyCarried(evt.Type) {
					return nil // its dead letter or retry has or had it, or only another version reacts to it
				}
				// same as the projection: decode this process's own types
				// only, and into a copy of the shared event
				decoded, err := c.decodeEvent(ctx, evt)
				if err != nil {
					return err
				}
				// The event that a leader comes to first may have been tried before,
				// by another build, and may still be under way elsewhere. So may any that
				// was in the log as this instance took over, if that build came to it first.
				// And so may one logged since, if a leader that was only thought dead has gone on:
				// that one leaves a mark (touchCheckpoint), which the flusher reads.
				tried, before := again, again || c.deliveries.triedBefore(d) || d.seq <= pos.touched
				if tried {
					if err := c.touchCheckpoint(ctx, c.db, d); err != nil {
						return err
					}
				}
				// a durable retry already owns this event: the
				// redelivery converges on it rather than reacting twice
				owned := c.retryPending
				if before {
					owned = c.retryArmed // also if this build has nothing that arms one
				}
				var pending bool
				if !before && p.Version == 0 && p.armsRetries() {
					// The same look also finds that mark if it is newer, and what was settled.
					look, err := c.lookLogged(ctx, d)
					switch {
					case err != nil:
						return err
					case look.passed:
						return nil // and the checkpoint is read again
					case look.version != nil && *look.version <= 0:
						finished = &attempt{delivery: d, c: c, settled: true}
						return nil
					}
					pending, before = look.armed, look.touched || look.version != nil
				} else if pending, err = owned(ctx, p, decoded); err != nil {
					return err
				}
				if again = false; pending {
					return nil
				}
				begins := open.version
				if p.Version == 0 && before {
					// With versions, beginDelivery asks for each event.
					s, parked, passed, err := c.triedDelivery(ctx, d)
					if err != nil || passed {
						return err // if it is passed, the checkpoint is read again
					}
					if s.over() {
						finished = &attempt{delivery: d, c: c, settled: true}
						return nil
					}
					if begins = s.version; parked {
						begins = max(begins, 1) // its letter can be moved while this runs
					}
				}
				at, a, err := c.beginDelivery(ctx, p, d, evt.Type, begins, d.notPassed)
				if err == nil && at == nil {
					raw, err := c.undecodedEnvelope(ctx, evt)
					if err != nil {
						return err
					}
					return c.holdDeliveryNow(ctx, d, a.version, raw, 0)
				}
				if err == nil {
					// If it was tried, a dead letter may be left of that, also
					// where no row was: finishLogged has to look. One without versions
					// has looked above, and what is left since is marked (touchCheckpoint).
					a.fresh, a.tried, a.logged = a.fresh && !before, tried, true
					if err = c.runDelivery(whileLeading(ctx, leads), runner, at, a, decoded); err == nil && a.done {
						finished = a
						return nil
					}
					a.leave(ctx)
				}
				switch lost := (*lostDelivery)(nil); {
				case err == nil:
				case !errors.As(err, &lost):
					return err
				case lost.settled:
					finished = &attempt{delivery: d, c: c, settled: true}
				default: // its dead letter or retry has it, and keeps its row
					c.log.InfoContext(ctx, "a delivery went to another attempt while it ran", "error", err)
				}
				return nil
			},
			// an applied event is written at once, from where the runner
			// last left the row. A stop does not cut that off: the event has been
			// handled, and the next leader would do it again (recording)
			save: func(ctx context.Context, seq int64) (bool, error) {
				ctx = recording(ctx)
				defer share()
				if finished != nil {
					defer finished.leave(ctx)
					return c.finishLogged(ctx, pos, finished)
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

// errProcessGone ends a walk at an event that this instance waited too long to
// react to: the process is another one's by now. The event is left as it is.
var errProcessGone = errors.New("loom: the process went to another instance")

type leadsKey struct{}

// whileLeading has every reaction under ctx ask leads just before it begins (react), whatever it
// waited for until then. Without it a reaction needs no lead, as an operator's redrive or one from the bus.
func whileLeading(ctx context.Context, leads func() bool) context.Context {
	return context.WithValue(ctx, leadsKey{}, leads)
}

func stillLeads(ctx context.Context) bool {
	leads, _ := ctx.Value(leadsKey{}).(func() bool)
	return leads == nil || leads()
}

// reactWithRetry counts reaction attempts that can proceed. A reaction
// blocked by a live submission lease can resume without spending one.
//
// Another attempt can settle the delivery, or an operator move it, while this one
// waits between two of them. So each but the first asks the store, and the reaction
// does not run again for a delivery that is lost.
func (c *Client) reactWithRetry(ctx context.Context, p *ReactorDef, evt *Event, limit int) (int, error) {
	var err error
	for attempt := 0; attempt < limit; attempt++ {
		if err := ctx.Err(); err != nil {
			return attempt, err
		}
		err = nil
		if attempt > 0 {
			err = attemptOf(ctx).stands(ctx, c.db)
		}
		if err == nil {
			err = c.react(ctx, p, evt)
		}
		said := asked(err)
		if _, pending := submissionRetryAt(said); pending && !IsPersistent(said) {
			return attempt, err
		}
		// These responses have already determined the next useful action.
		var lookup *effectLookupUncertain
		_, classified := workflowRetryAt(said)
		if classified || err == nil || attempt+1 == limit || IsNotYet(said) || IsPersistent(said) || errors.As(said, &lookup) || c.refusedCall(said) || errors.Is(said, ErrDeliveryLost) || errors.Is(said, errProcessGone) {
			return attempt + 1, err
		}
		if err := c.pauseRetry(ctx, attempt); err != nil {
			return attempt + 1, err
		}
	}
	return limit, err
}

// runDelivery reacts for the log runner or the bus, and parks the event or arms a
// retry if the reaction fails. It answers an ErrDeliveryLost if the attempt lost.
func (c *Client) runDelivery(ctx context.Context, runner string, at *ReactorDef, a *attempt, evt *Event) error {
	ctx = withAttempt(ctx, a)
	attempts, err := func() (int, error) {
		defer a.rest()
		return c.reactWithRetry(ctx, at, evt, processRetries)
	}()
	if err != nil {
		return c.exhausted(ctx, runner, at, evt, err, attempts)
	}
	a.done = true
	// Effects that failed before and that this reaction did not call are
	// superseded. Should this fail, they stay failed: the delivery is done all the same.
	if err := a.retireEffects(ctx, c.db); err != nil {
		c.log.WarnContext(ctx, "failed effects not retired", "runner", runner, "error", err)
	}
	return nil
}

// pauseRetry waits between immediate attempts. A replay does not: nothing
// outside changes for it.
func (c *Client) pauseRetry(ctx context.Context, attempt int) error {
	if c.isolated != nil || c.stepped { // a stepped client's caller moves the time
		return ctx.Err()
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(time.Duration(attempt+1) * 100 * time.Millisecond):
		return nil
	}
}

// react runs one reaction, and dispatches what it answers. The log runner may have waited for a
// lot since it had the lead: a share, its turn, the store, the pause after a failed attempt. So this is
// where it is asked for the lead, with nothing left to wait for.
func (c *Client) react(ctx context.Context, p *ReactorDef, evt *Event) error {
	ctx = withReader(ctx, c)
	ctx = withEffectScope(ctx, c, p, evt)
	if err := ctx.Err(); err != nil { // it may have ended while the store was asked about the delivery
		return err
	}
	if !stillLeads(ctx) {
		return errProcessGone
	}
	cmds, err := p.React(ctx, evt)
	if es, _ := ctx.Value(effectScopeKey{}).(*effectScope); es != nil {
		if refused := es.refusal(); refused != nil {
			return refused // a replay goes no further than the call it refused
		}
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
	return c.answer(ctx, cmds)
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
		ctx = c.withRun(ctx, lifetime)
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
		if !current && env.Service == c.reg.Service {
			return nil // not ours; other services' events share the bus
		}
		d := delivery{process: p.Name, service: env.Service, seq: env.GlobalSeq, itself: env.Service == c.reg.Service}
		var stored foreignDelivery
		if !current && p.Version == 0 && c.deliveries.mayBeForeign(p.Name) == 0 {
			return nil // as openForeign would find: most events on the bus end here
		}
		bare := bareEvent(env)
		d.event, d.unsure = eventID(bare)
		if !current {
			// without versions that is no statement, unless the process has such a delivery open
			if stored, err = c.openForeign(ctx, p, d); err != nil || !stored.done && stored.version == 0 && !stored.traced {
				return err
			}
		}
		// join the trace of the dispatch that published this event
		ctx, end := c.tel.span(extractTrace(ctx, env), "loom.consume",
			append(metaAttrs(env.Meta),
				attribute.String("loom.process", p.Name), attribute.String("loom.event", env.Type),
				attribute.String("loom.source", env.Service), attribute.Int64("loom.global_seq", env.GlobalSeq))...)
		defer func() { end(retErr) }()

		// The decoding comes before the store is asked: an upcast can take long, and another
		// attempt can settle the delivery meanwhile. One that never could be decoded is handled
		// once its dead letter is dismissed, and must not park again, so that counts only after.
		// Where the row was asked for above, beginDelivery asks again if the process has versions.
		evt, undecodable := c.eventFromEnvelope(ctx, env)
		if current || p.Version == 0 {
			if stored, err = c.foreignDelivery(ctx, p, d); err != nil {
				return err
			}
		}
		// v0.223.0 parks one that it cannot decode without a look at the receipts and the retries. So the number alone does not do: another
		// event can have that. One that no version of the process reacts to is none of its own, whatever has the number.
		parks := undecodable != nil && (current || contains(foreign, env.Type) && (stored.version != 0 || stored.traced))
		if parks {
			stored.done = stored.own
		}
		if stored.done {
			c.tel.count(ctx, c.tel.dedupHits, 1, attribute.String("loom.process", p.Name))
			if stored.version != 0 { // whoever wrote the receipt had no row, or was cut off
				return c.dropDeliveryNow(ctx, d)
			}
			return nil
		}
		if stored.armed != nil && !parks && (!current || c.leavesToRetry(p, stored.armed, bare)) {
			return nil // a durable retry owns it, and marks it processed
		}

		begins := stored.version
		if begins == 0 && stored.traced {
			begins = 1
		}
		if p.Version == 0 && begins == 1 && p.reactionTo(1, env.Type) != nil {
			// The row that a retry or a redrive has or left. This attempt does without, as one
			// that finds none: if nobody has the row any more it goes (sweepDeliveries).
			begins = 0
		}
		// Also if it cannot be decoded: its dead letter is one of
		// this version, and not one from before versions.
		at, a, err := c.beginDelivery(ctx, p, d, env.Type, begins, nil)
		if settledDelivery(err) != nil {
			return nil
		}
		if err != nil {
			return err
		}
		if at == nil {
			// published events have no @pii fields to seal
			held := bareEvent(env)
			held.Data = env.Data
			raw, err := c.sealedEnvelope(ctx, c.db, held)
			if err != nil {
				return err
			}
			return c.holdDeliveryNow(ctx, d, a.version, raw, 0)
		}
		if undecodable != nil {
			c.log.ErrorContext(ctx, "undecodable foreign event", "process", p.Name, "type", env.Type, "error", undecodable)
			return c.parkUndecoded(withAttempt(ctx, a), "process:"+p.Name, env, undecodable, a.version)
		}
		if err = c.runDelivery(ctx, "process:"+p.Name, at, a, evt); err == nil && a.done {
			err = c.finishForeign(ctx, a)
		}
		a.leave(ctx)
		var lost *lostDelivery
		if errors.As(err, &lost) && !lost.gone {
			// Settled, or moved: then a dead letter has it. The bus is done with it.
			// If nothing says so (its retry was canceled), the bus has to bring it again.
			c.log.InfoContext(ctx, "a delivery went to another attempt while it ran", "error", err)
			if lost.settled && a.version > 0 {
				return c.dropDeliveryNow(ctx, d) // a receipt may be all that the other one left
			}
			return nil
		}
		return err
	})
}

func (c *Client) eventFromEnvelope(ctx context.Context, env *Envelope) (*Event, error) {
	payload, err := c.decode(ctx, env.Type, env.SchemaVersion, env.Data)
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
	if _, unsure := eventID(evt); unsure {
		evt.is = envelopeID(env)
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
