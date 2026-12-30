package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
)

// The version of a delivery (ADR 0022): of the reaction of one process to one
// event, with its effects, retries and dead letter. loom_delivery_versions has a
// row for each unfinished delivery of a process that declares @v, and for a redrive
// or a retry of any process.
//
//   - beginDelivery writes it before the reaction, and never changes one that is
//     there. So a retry, a crash, a dead letter and a redrive all go on with the
//     reaction that the delivery began with, which finds the effects it left.
//   - Whoever finishes the delivery settles it, and the row says so until the
//     checkpoint has passed the event and no dead letter or retry names it. A
//     receipt does the same for an event of another service. A dismissal
//     leaves its own mark (endDismissed). What several attempts at one delivery
//     do to each other is in workflow_attempt.go.
//   - The effects of a delivery keep its version (loom_effects), so that a fork's
//     copy of it is at that version too and finds them (ForkStream).
//   - A version that no reaction of the build fits runs nothing, and neither does
//     one whose reaction no longer subscribes to the event (reactionTo), or gets it
//     only from another service now (reactsToLogged: a leader and a fork ask that, a
//     retry and a redrive do not). The delivery becomes a dead
//     letter (holdDelivery) and keeps its row, for a redrive on a build that has the
//     version, or as another one (workflow_redrive.go).
//   - A new leader reads the rows before its processes step (resumeDeliveries).
//     Only so does it learn of a delivery whose event the build no longer
//     subscribes to: the walk over the log would pass it.
//
// A process that declares no version writes no row for an event that it is given
// once, and is version 1 to the rows that another build left.

// dismissedDelivery is the version that a dismissed delivery is left with. No
// reaction has it.
const dismissedDelivery = 0

// effectVersion is the definition_version of the effects of a delivery to p, the
// process as reactionAt has it: nil if no version was declared.
func (p *ReactorDef) effectVersion() *int {
	if p.Version == 0 {
		return nil
	}
	return &p.Version
}

// reactionAt is the process as a delivery at that version has it, or nil if this
// build carries no reaction of the version. Its Version is the delivery's, so
// one above 0 says that the delivery has a row.
func (p *ReactorDef) reactionAt(version int) *ReactorDef {
	def := *p
	if version != max(p.Version, 1) {
		i := slices.IndexFunc(p.Carried, func(r ReactionDef) bool { return r.Version == version })
		if i < 0 {
			return nil
		}
		r := p.Carried[i]
		def.Events, def.Subs, def.Effects, def.IdempotentEffects, def.React = r.Events, r.Subs, r.Effects, r.IdempotentEffects, r.React
	}
	if def.React == nil {
		return nil
	}
	def.Version, def.Carried = version, nil
	return &def
}

// reactionTo is reactionAt for a delivery of an event of that type. It is nil too if the
// reaction of the version does not subscribe to the event: it would answer nothing, and
// that would count as a success of what an older build has begun. p may be nil.
func (p *ReactorDef) reactionTo(version int, event string) *ReactorDef {
	if p == nil {
		return nil
	}
	if at := p.reactionAt(version); at != nil && contains(at.Events, event) {
		return at
	}
	return nil
}

// reactsToLogged reports that a reaction of p to an event of the service's own log is there and
// that the walk over the log brings it the event. It brings none that the build has as an event
// of another service (splitSubscriptions), also if a process reacts to that. p may be nil.
func (c *Client) reactsToLogged(p *ReactorDef, version int, event string) bool {
	local, _ := c.splitEvents([]string{event})
	return len(local) > 0 && p.reactionTo(version, event) != nil
}

// carriedReactions are the versions that this build has a reaction of.
func (p *ReactorDef) carriedReactions() []int {
	carries := []int{max(p.Version, 1)}
	for _, r := range p.Carried {
		carries = append(carries, r.Version)
	}
	slices.Sort(carries)
	return slices.Compact(carries)
}

// allEvents are the events that a reaction of any version is for.
func (p *ReactorDef) allEvents() []string {
	all := p.Events
	for _, r := range p.Carried {
		for _, name := range r.Events {
			if !contains(all, name) {
				all = append(slices.Clip(all), name)
			}
		}
	}
	return all
}

// onlyCarried reports an event that another version than the current one reacts to.
func (p *ReactorDef) onlyCarried(event string) bool {
	return !contains(p.Events, event) && contains(p.allEvents(), event)
}

// noReaction is the failure of a delivery that no reaction fits. raw is its event as a
// dead letter keeps it.
func (c *Client) noReaction(process string, version int, raw []byte) *WorkflowFailure {
	var remedy string
	switch p := c.process(process); {
	case p == nil:
		remedy = fmt.Sprintf("this build has no process %s: deploy a build that carries version %d, then redrive the dead letter, or redrive it as another version", process, version)
	case p.reactionAt(version) == nil:
		remedy = fmt.Sprintf("this build carries %s at %v: deploy a build that carries version %d, then redrive the dead letter, or redrive it as another version", process, p.carriedReactions(), version)
	case envelopeType(raw) == "":
		remedy = "its event cannot be read, not even its type: look at the envelope of the dead letter, then dismiss it"
	case p.reactionTo(version, envelopeType(raw)) != nil: // see reactsToLogged
		event := envelopeType(raw)
		remedy = fmt.Sprintf("this build has %s as an event of %s, and does not bring %s one from the service's own log: redrive the dead letter, or dismiss it", event, c.reg.eventDef(event).Service, process)
	default:
		remedy = fmt.Sprintf("version %d of %s in this build does not react to %s: deploy a build in which it does, then redrive the dead letter, or redrive it as another version, or dismiss it", version, process, envelopeType(raw))
	}
	return &WorkflowFailure{Class: FailureDependency, Code: NoWorkflowHandler, Owner: LoopParkedOwner, Remedy: remedy}
}

// envelopeType is the type of the event in the envelope of a dead letter or a retry, or "".
func envelopeType(raw []byte) string {
	evt, _ := decodeHead(raw)
	return evt.Type
}

// endDismissed is closeDelivery for a dismissal. Nobody finished the reaction, so
// the row becomes the mark that a later build passes the event by, and another
// letter of the delivery is not redriven. It takes the checkpoint's row first: a
// leader that passes the event meanwhile either has done so, and there is no mark,
// or finds the mark (dropDismissed). A delivery that was settled stays that.
//
// One of another service's event gets its receipt. The row is locked before that, as by
// an attempt that settles the delivery.
func (c *Client) endDismissed(ctx context.Context, tx Tx, d delivery) error {
	if c.foreign(d) {
		if _, err := tx.Exec(ctx, `SELECT 1 FROM loom_delivery_versions WHERE service=$1 AND process=$2 AND event_key=$3 FOR UPDATE`,
			c.reg.Service, d.process, d.key()); err != nil {
			return err
		}
		if _, err := writeReceiptOf(ctx, tx, d, true, "true", c.reg.Service, d.process, d.key()); err != nil {
			return err
		}
		return c.dropDelivery(ctx, tx, d, false)
	}
	passed, err := c.lockCheckpoint(ctx, tx, d.process)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO loom_delivery_versions (service, process, event_key, version, began_at) VALUES ($1,$2,$3,$4,$5)
		ON CONFLICT (service, process, event_key) DO UPDATE SET version = EXCLUDED.version WHERE loom_delivery_versions.version > 0`,
		c.reg.Service, d.process, d.key(), dismissedDelivery, c.workflowNow()); err != nil {
		return err
	}
	return c.dropPassed(ctx, tx, d.process, passed)
}

// dropDismissed removes what says that deliveries were dismissed or settled which
// the checkpoint of their process has passed. It asks the store once for each that
// this leader passed by without a reaction, since its letter may be dismissed or
// redriven later. What it cannot know of, the next leader removes
// (resumeDeliveries), or the next one who settles a delivery (dropPassed).
func (c *Client) dropDismissed(ctx context.Context, process string, passed int64) error {
	o := &c.deliveries
	o.mu.Lock()
	defer o.mu.Unlock()
	due := o.undropped(process, passed)
	if len(due) == 0 {
		return nil
	}
	if err := c.dropPassed(ctx, c.db, process, passed); err != nil {
		return err
	}
	for _, id := range due {
		open := o.local[id]
		open.dropped = true
		o.local[id] = open
	}
	return nil
}

// undropped are the deliveries that dropDismissed has yet to ask the store for. The caller has the lock.
func (o *openDeliveries) undropped(process string, passed int64) (due []string) {
	for id, open := range o.local {
		if open.parked && !open.dropped && open.process == process && open.seq <= passed {
			due = append(due, id)
		}
	}
	return due
}

// markDelivery notes in the envelope of a dead letter which version its delivery
// was at, for one that has no row (startedAt). An older Loom ignores it.
func markDelivery(raw []byte, version int) []byte {
	raw = namedAsWritten(raw)
	var doc map[string]json.RawMessage
	if version == 0 || json.Unmarshal(raw, &doc) != nil || doc == nil {
		return raw
	}
	doc["delivery_version"], _ = json.Marshal(version)
	marked, err := json.Marshal(doc)
	if err != nil {
		return raw
	}
	return marked
}

// startedAt is the version of a delivery that has no row, as those that a Loom
// before versions left: that of its effects, else what its letter or retry says, else 0.
func (c *Client) startedAt(ctx context.Context, d delivery, said int) (version int, err error) {
	err = c.db.QueryRow(ctx, `SELECT coalesce(max(definition_version), $3::int) FROM loom_effects WHERE service=$1 AND scope=$2`,
		c.reg.Service, d.scope(), said).Scan(&version)
	return version, err
}

// deliveryVersion is the recorded version of an open delivery, or 0 or less.
func (c *Client) deliveryVersion(ctx context.Context, d delivery) (version int, err error) {
	err = c.db.QueryRow(ctx, `SELECT version FROM loom_delivery_versions WHERE service=$1 AND process=$2 AND event_key=$3`,
		c.reg.Service, d.process, d.key()).Scan(&version)
	if errors.Is(err, ErrNoRows) {
		return 0, nil
	}
	return version, err
}

// holdDelivery makes a delivery that no reaction fits a dead letter, unless it
// is one. raw is its event as a dead letter keeps it. The row is locked, since
// the client that made a fork may hold a copy at the time that the leader does.
func (c *Client) holdDelivery(ctx context.Context, tx Tx, d delivery, version int, raw []byte, attempts int) error {
	var recorded int
	if d.itself { // it has no row
		if s, err := c.deliveryState(ctx, tx, d); err != nil || s.over() {
			return err
		}
	} else {
		err := tx.QueryRow(ctx, `SELECT version FROM loom_delivery_versions WHERE service=$1 AND process=$2 AND event_key=$3 FOR UPDATE`,
			c.reg.Service, d.process, d.key()).Scan(&recorded)
		switch {
		case errors.Is(err, ErrNoRows):
			// Whoever asks has read the row, so another finished the delivery since. Or it finished another event with
			// the number: then this one is held without a row, and its letter names the version.
			if stands, err := (&attempt{delivery: d, c: c, version: max(version, 1)}).standsWithoutRow(ctx, tx); err != nil || !stands {
				return err
			}
		case err != nil:
			return err
		case recorded <= 0:
			return nil // dismissed or settled since the caller read the row
		}
	}
	if parked, err := c.hasLetter(ctx, tx, d, raw); err != nil || parked {
		return err
	}
	failure := c.noReaction(d.process, version, raw)
	failureRaw, err := workflowFailureJSON(failure)
	if err != nil {
		return err
	}
	if err := (&attempt{delivery: d, c: c, version: recorded}).holds(ctx, tx); err != nil {
		return err
	}
	if _, err := c.writeLetter(ctx, tx, nil, newLetter{runner: "process:" + d.process, envelope: markDelivery(raw, version), text: failure.Error(),
		attempts: attempts, failure: failureRaw}); err != nil {
		return err
	}
	if err := c.auditDeliveryHold(ctx, tx, d, version, raw, failure); err != nil {
		return err
	}
	c.tel.count(ctx, c.tel.parked, 1, attribute.String("loom.runner", "process:"+d.process))
	c.log.WarnContext(ctx, "delivery held as a dead letter: no reaction of this build fits its version, and no other runs", "process", d.process,
		"event", d.key(), "version", version, "owner", failure.Owner, "remedy", failure.Remedy)
	return nil
}

// hasLetter says whether a dead letter has the event in raw. The number alone does not say so: an event
// from the bus can have that of another one, of the log or of a publisher with the same name.
func (c *Client) hasLetter(ctx context.Context, tx Tx, d delivery, raw []byte) (bool, error) {
	parked, err := decodeHead(raw)
	if err != nil {
		return false, nil // likewise
	}
	evt := parked.letter()
	if err := c.askLog(ctx, tx, &d, evt); err != nil || d.unsure {
		return false, err // unsure: it can be another one, and must not be lost
	}
	unit := time.Nanosecond
	if !c.foreign(d) {
		unit = time.Microsecond // one of the two can come from the log
	}
	rows, err := tx.Query(ctx, `SELECT `+c.letterEventSQL()+`
		FROM loom_dead_letters WHERE service=$1 AND runner=$2 AND `+c.letterIs(3), c.reg.Service, "process:"+d.process, d.key())
	if err != nil {
		return false, err
	}
	letters, err := collectRows(rows, func(row ScanRow) (l letterEvent, err error) { return l, l.scan(row) })
	return slices.ContainsFunc(letters, func(l letterEvent) bool {
		if l.Unkept != "" && evt.Unkept == "" {
			return false // no redrive takes that letter, also if it is of this event
		}
		if !l.whole() || !evt.whole() {
			return l.Is == evt.Is
		}
		return l.is(evt.eventMembers, unit)
	}), err
}

// holdDeliveryNow is holdDelivery by itself.
func (c *Client) holdDeliveryNow(ctx context.Context, d delivery, version int, raw []byte, attempts int) error {
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := c.holdDelivery(ctx, tx, d, version, raw, attempts); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// holdLetter has the letter of a delivery that no reaction fits say so, if it
// was parked for another failure. The same statement takes it off the redrive ladder: from
// then on only an operator redrives it. It answers that failure.
func (c *Client) holdLetter(ctx context.Context, claim redriveClaim, d delivery, version int, raw []byte) error {
	failure := c.noReaction(d.process, version, raw)
	failureRaw, err := workflowFailureJSON(failure)
	if err != nil {
		return err
	}
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	tag, err := tx.Exec(ctx, `UPDATE loom_dead_letters SET error=$3, workflow_failure=$4, redrive_at=NULL
		WHERE service=$1 AND id=$2 AND redrive_claim=$6 AND (coalesce(workflow_failure->>'code', '') <> $5 OR redrive_at IS NOT NULL)`,
		c.reg.Service, claim.id, failure.Error(), failureRaw, NoWorkflowHandler, claim.token)
	if err != nil {
		return err
	}
	if tag.RowsAffected() > 0 {
		if err := c.auditDeliveryHold(ctx, tx, d, version, raw, failure); err != nil {
			return err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	return failure
}

func (c *Client) auditDeliveryHold(ctx context.Context, tx Tx, d delivery, version int, raw []byte, failure *WorkflowFailure) error {
	return c.writeWorkflowRecord(ctx, tx, WorkflowRecord{Action: "hold", Outcome: workflowDone, Instance: envelopeInstance(raw),
		Process: d.process, Event: d.key(), From: version, Reason: failure.Remedy, At: c.workflowNow()})
}

// envelopeInstance is the instance whose event a dead letter has. If it cannot
// be read, the delivery's key names the event all the same.
func envelopeInstance(raw []byte) ChildRef {
	of, _ := decodeHead(raw)
	return ChildRef{of.AggregateType, of.Namespace, of.AggregateID}
}

// openDeliveries is what this instance knows of the rows without asking.
type openDeliveries struct {
	mu sync.Mutex
	// term is the lease that local was read under, counted from 1 (leaderFlag.term)
	term int64
	// head is the end of the log as that lease began. Any event up to it may have been
	// tried before: a build that subscribed to other events came to another one first.
	head int64
	// took is when that lease began, in Unix nanoseconds: see Client.tookOverLately
	took atomic.Int64
	// forked is the last fork's copy of an event that local is known to cover
	forked int64
	// local are the deliveries of this service's events that the checkpoint of
	// their process has not passed. Only the leader has any.
	local map[string]openDelivery
	// foreign are the processes that may have an open delivery from another
	// service. Their consumers ask for its version also if they declare none, for each event
	// that they do not react to, until one is told that no such row is left (noneForeign). The
	// number is another one each time that the process is noted.
	foreign map[string]int64
	noted   int64 // the last of those numbers
}

type openDelivery struct {
	delivery
	version int
	parked  bool // a dead letter has it, or it is over: the process passes it
	waits   bool // its retry was armed as this was read, and may have run since
	dropped bool // the row was asked to go, if it says that the delivery is over
}

func (o *openDeliveries) find(d delivery) (openDelivery, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	open, ok := o.local[d.process+"/"+d.key()]
	return open, ok
}

// triedBefore says that another leader may have come to the event of a delivery, so that
// the store has to be asked. It is not so for any that was logged since the takeover.
func (o *openDeliveries) triedBefore(d delivery) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	_, known := o.local[d.process+"/"+d.key()]
	return known || d.seq <= o.head
}

func (o *openDeliveries) forget(d delivery) {
	o.mu.Lock()
	defer o.mu.Unlock()
	delete(o.local, d.process+"/"+d.key())
}

// mayBeForeign answers the number that the process was noted with, or 0 if it was not.
func (o *openDeliveries) mayBeForeign(process string) int64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.foreign[process]
}

func (o *openDeliveries) expectForeign(process string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.noteForeign(process)
}

// noteForeign is expectForeign for one who has the lock.
func (o *openDeliveries) noteForeign(process string) {
	if o.foreign == nil {
		o.foreign = map[string]int64{}
	}
	o.noted++
	o.foreign[process] = o.noted
}

// noneForeign says that the store had no such row of the process, as read after mayBeForeign
// answered noted. If the process was noted again since, that read may be too old to have the row.
func (o *openDeliveries) noneForeign(process string, noted int64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.foreign[process] == noted {
		delete(o.foreign, process)
	}
}

// findOpenDeliveries reads, for Start, whether there are deliveries that need
// what this build may lack: local reports one of an event of this service, which
// only a leader sees to, and foreign names the processes that have one from
// another service, which only a subscription gets back.
func (c *Client) findOpenDeliveries(ctx context.Context) (local bool, foreign []string, err error) {
	rows, err := c.db.Query(ctx, `SELECT process, event_key FROM loom_delivery_versions WHERE service=$1 AND version > 0 ORDER BY process, event_key`, c.reg.Service)
	if err != nil {
		return false, nil, err
	}
	open, err := collectRows(rows, scanDelivery)
	if err != nil {
		return false, nil, err
	}
	for _, d := range open {
		if d.service == c.reg.Service {
			local = true
		} else if !contains(foreign, d.process) {
			foreign = append(foreign, d.process)
			c.deliveries.expectForeign(d.process)
		}
	}
	return local, foreign, nil
}

func scanDelivery(row ScanRow) (d delivery, err error) {
	var key string
	if err := row.Scan(&d.process, &key); err != nil {
		return d, err
	}
	return d, d.readKey(key)
}

// readKey takes the event from a delivery's key.
func (d *delivery) readKey(key string) (err error) {
	i := strings.LastIndexByte(key, ':')
	if i < 0 {
		return fmt.Errorf("loom: %q is no event of a delivery", key)
	}
	d.service = key[:i]
	d.seq, err = strconv.ParseInt(key[i+1:], 10, 64)
	return err
}

// runOpenDeliveries does what the first step of a process does for a new leader,
// for a build that has no process to step.
func (c *Client) runOpenDeliveries(ctx context.Context, poll time.Duration) {
	t := time.NewTicker(poll)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if !c.leading() || !c.newest() {
			continue
		}
		if !c.deliveries.unread(c.leader.term.Load(), "", &runnerPos{}) {
			continue
		}
		// It takes a share, as in processStep, but none of those that only reactions have.
		end, err := c.shares.forTimer(ctx, func() func() { return func() {} })
		if err != nil {
			return
		}
		if c.newest() && c.leading() {
			err = c.resumeDeliveries(ctx)
		}
		end()
		if err != nil && ctx.Err() == nil {
			c.log.ErrorContext(ctx, "reading the open deliveries failed", "error", err)
		}
	}
}

// resumeDeliveries reads the open deliveries, once each time that this instance
// takes the lease, and makes those that no reaction of the build fits dead
// letters. No process may step before it has succeeded: the walk passes an event
// that the build does not subscribe to, and what the checkpoint has passed
// counts as finished.
//
// It leaves two kinds to those who have them. A retry meets the check when its
// time comes, and until then the process asks for it. A delivery from another service does when the bus delivers it
// again, since nobody else has the event.
func (c *Client) resumeDeliveries(ctx context.Context) error {
	o := &c.deliveries
	o.mu.Lock()
	defer o.mu.Unlock()
	term := c.leader.term.Load() + 1
	if o.term == term {
		return nil
	}
	o.took.Store(c.workflowNow().UnixNano())
	if err := c.readDeliveries(ctx, o); err != nil {
		return err
	}
	head, err := c.maxLogSeq(ctx)
	if err != nil {
		return err
	}
	o.term, o.head = term, head
	return nil
}

// tookOverLately says that this instance took the lease less than attemptLease ago, or
// takes it now. The leader before it, which it does not know, may still be at an event then.
func (c *Client) tookOverLately() bool {
	took := c.deliveries.took.Load()
	return took != 0 && c.workflowNow().UnixNano()-took < int64(c.attemptLease)
}

// resumeForks reads the open deliveries again if a fork's copy is among the
// events that a process is about to walk. A fork can come at any time of a lease,
// and its copies have open deliveries at the versions of their effects. The
// events were read before, so the store has the rows of all of them by now.
func (c *Client) resumeForks(ctx context.Context, events []*Event) error {
	last := lastForked(events)
	o := &c.deliveries
	o.mu.Lock()
	defer o.mu.Unlock()
	if last <= o.forked {
		return nil
	}
	if err := c.readDeliveries(ctx, o); err != nil {
		return err
	}
	o.forked = last
	return nil
}

// lastForked is the last of the events that is a fork's copy, or 0.
func lastForked(events []*Event) (last int64) {
	for _, evt := range events {
		if strings.HasPrefix(evt.Meta.CausationID, forkCause) {
			last = evt.GlobalSeq
		}
	}
	return last
}

// newForks says whether resumeForks has anything to do for events.
func (o *openDeliveries) newForks(events []*Event) bool {
	last := lastForked(events)
	o.mu.Lock()
	defer o.mu.Unlock()
	return last > o.forked
}

// unread says whether resumeDeliveries has anything to do in that term, or dropDismissed
// for a process that is at pos.
func (o *openDeliveries) unread(term int64, process string, pos *runnerPos) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.term != term+1 || pos.known && pos.exists && len(o.undropped(process, pos.persisted)) > 0
}

// readDeliveries is resumeDeliveries without the question whether it is due. The
// caller has the lock.
func (c *Client) readDeliveries(ctx context.Context, o *openDeliveries) error {
	adopted, err := c.adoptDeliveries(ctx)
	if err != nil {
		return err
	}
	type row struct {
		delivery
		version int
		passed  int64 // the checkpoint of its process
		waits   bool  // for its retry
	}
	// one snapshot: a retry is there before the checkpoint passes its event
	rows, err := c.db.Query(ctx, `
		SELECT v.process, v.event_key, v.version,
		       coalesce((SELECT global_seq FROM loom_checkpoints WHERE service=$1 AND runner='process:' || v.process), 0),
		       EXISTS (SELECT 1 FROM loom_timers t WHERE t.service=$1 AND t.key='`+retryTimerType+`:process:' || v.process || '/' || v.event_key AND t.`+isRetry+`)
		FROM loom_delivery_versions v WHERE v.service=$1 ORDER BY v.began_at, v.process, v.event_key`, c.reg.Service)
	if err != nil {
		return err
	}
	open, err := collectRows(rows, func(s ScanRow) (r row, err error) {
		var key string
		if err := s.Scan(&r.process, &key, &r.version, &r.passed, &r.waits); err != nil {
			return r, err
		}
		return r, r.readKey(key)
	})
	if err != nil {
		return err
	}
	local := map[string]openDelivery{}
	var parked map[string]bool
	if len(open) > 0 {
		ids := map[string]bool{}
		for _, d := range open {
			ids[d.process+"/"+d.key()] = true
		}
		if parked, err = c.parkedDeliveries(ctx, ids); err != nil {
			return err
		}
	}
	for _, d := range open {
		id := d.process + "/" + d.key()
		p := c.process(d.process)
		switch {
		case d.service != c.reg.Service:
			// an older Loom that finished it left the row
			done, err := c.alreadyProcessed(ctx, d.process, d.key())
			if err == nil && done {
				err = c.dropDeliveryNow(ctx, d.delivery)
			}
			if err != nil {
				return err
			}
			if !done {
				o.noteForeign(d.process)
			}
		case d.version <= 0 && d.seq > d.passed:
			local[id] = openDelivery{delivery: d.delivery, parked: true}
		case d.waits:
			if d.seq > d.passed {
				local[id] = openDelivery{delivery: d.delivery, version: d.version, waits: true}
			}
		case d.seq <= d.passed:
			if !parked[id] {
				// Finished by an older Loom, which knows no versions. Or
				// settled or dismissed before the checkpoint had passed it.
				if err := c.dropDeliveryNow(ctx, d.delivery); err != nil {
					return err
				}
			}
		case parked[id]:
			local[id] = openDelivery{delivery: d.delivery, version: d.version, parked: true}
		case p == nil && !c.holdsRemovedLoops():
			c.log.WarnContext(ctx, "delivery to a process that this build does not have; without a generation a newer build may have it", "process", d.process, "event", d.key(), "version", d.version)
		default:
			evt, err := c.loggedEvent(ctx, d.delivery)
			if err != nil {
				return err
			}
			if evt != nil && c.reactsToLogged(p, d.version, evt.Type) {
				local[id] = openDelivery{delivery: d.delivery, version: d.version}
				continue
			}
			if slices.Contains(adopted, d.delivery) {
				// Until now it ran without versions, and may be under way there still.
				if err := (&attempt{delivery: d.delivery, c: c}).unlisted(ctx, c.db); err != nil {
					return err
				}
			}
			held, err := c.holdLogged(ctx, d.delivery, d.version, evt)
			if err != nil {
				return err
			}
			if held {
				local[id] = openDelivery{delivery: d.delivery, version: d.version, parked: true}
			}
		}
	}
	// Who has no row of another service any more stays noted: its consumer finds that out with
	// the next event (noneForeign), also on an instance that never leads.
	o.local = local
	_, err = c.sweepAttempts(ctx, c.db, 1000)
	return err
}

// loggedEvent is the event of a delivery as this service's log has it, or nil if it is
// there no more.
func (c *Client) loggedEvent(ctx context.Context, d delivery) (*Event, error) {
	events, err := c.queryEvents(ctx, c.db, `
		SELECT global_seq, namespace, aggregate_type, aggregate_id, version, type, schema_version, at, correlation_id, causation_id, actor, `+eventPayloadSQL+`
		FROM loom_events WHERE service=$1 AND global_seq=$2`, c.reg.Service, d.seq)
	if err != nil || len(events) == 0 {
		return nil, err
	}
	return events[0], nil
}

// holdLogged is holdDelivery for an event of this service's log (loggedEvent). If it is
// there no more, nothing is left to react to.
func (c *Client) holdLogged(ctx context.Context, d delivery, version int, evt *Event) (held bool, err error) {
	if evt == nil {
		return false, c.dropDeliveryNow(ctx, d)
	}
	raw, err := c.undecodedEnvelope(ctx, evt)
	if err != nil {
		return false, err
	}
	return true, c.holdDeliveryNow(ctx, d, version, raw, 0)
}

// holdForked holds the deliveries of a fork's copies that this build has no
// reaction for. The leader does so when it comes to them, but a build without any
// process has none that would. A client that does not run, or that a newer build
// may be running beside, leaves it to those.
func (c *Client) holdForked(ctx context.Context, open []delivery) error {
	if len(open) == 0 || !c.started.Load() || !c.newest() || !c.holdsRemovedLoops() {
		return nil
	}
	for _, d := range open {
		version, err := c.deliveryVersion(ctx, d)
		if err != nil {
			return err
		}
		if version <= 0 {
			continue
		}
		evt, err := c.loggedEvent(ctx, d)
		if err != nil {
			return err
		}
		if evt != nil && c.reactsToLogged(c.process(d.process), version, evt.Type) {
			continue
		}
		if _, err := c.holdLogged(ctx, d, version, evt); err != nil {
			return err
		}
	}
	return nil
}

// undecodedEnvelope is sealedEnvelope for an event as the log has it. The build
// may not know its type, and then its @pii fields were never opened.
func (c *Client) undecodedEnvelope(ctx context.Context, evt *Event) ([]byte, error) {
	stored := *evt
	stored.Data = json.RawMessage(evt.raw)
	raw, err := c.sealedEnvelope(ctx, c.db, &stored)
	if err == nil && c.reg.eventDef(evt.Type) == nil {
		raw = markSealed(raw, sealedWhen{seq: evt.GlobalSeq, at: evt.At})
	}
	return raw, err
}

// adoptDeliveries records the version of what is under way without one: a delivery
// that the checkpoint has not passed, and that left an effect or a dead letter.
// It is the version of its effects, and 1 if they have none, as those from before
// versions were. Without an effect the last dead letter names it.
//
// An effect of a fork's copy is a copy itself, and a trace all the same: the
// reaction has to find it, or it makes the call that the source has made.
//
// It answers those that it has recorded.
func (c *Client) adoptDeliveries(ctx context.Context) (adopted []delivery, err error) {
	for _, p := range c.reg.Processes {
		if p.Version == 0 {
			continue
		}
		rows, err := c.db.Query(ctx, `
			INSERT INTO loom_delivery_versions (service, process, event_key, version, began_at)
			SELECT e.service, $2::text, e.service || ':' || e.global_seq,
				coalesce((SELECT max(f.definition_version) FROM loom_effects f
					WHERE f.service=$1 AND f.scope='process:' || $2::text || '/' || e.service || ':' || e.global_seq),
					CASE WHEN NOT EXISTS (SELECT 1 FROM loom_effects f WHERE f.service=$1 AND f.scope='process:' || $2::text || '/' || e.service || ':' || e.global_seq)
					THEN (SELECT `+c.versionIn(`envelope`, `delivery_version`)+` FROM loom_dead_letters l WHERE l.service=$1 AND l.runner='process:' || $2::text
						AND `+c.letterKey()+`=e.service || ':' || e.global_seq ORDER BY l.id DESC LIMIT 1) END, 1), $3::timestamptz
			FROM loom_events e
			WHERE e.service=$1 AND e.global_seq > coalesce((SELECT global_seq FROM loom_checkpoints WHERE service=$1 AND runner='process:' || $2::text FOR SHARE), 0) AND (
				EXISTS (SELECT 1 FROM loom_effects f WHERE f.service=$1 AND f.scope='process:' || $2::text || '/' || e.service || ':' || e.global_seq)
				OR e.service || ':' || e.global_seq IN (SELECT `+c.letterKey()+` FROM loom_dead_letters l
					WHERE l.service=$1 AND l.runner='process:' || $2::text)
				OR '`+retryTimerType+`:process:' || $2::text || '/' || e.service || ':' || e.global_seq IN (SELECT `+c.letterRetryKey()+` FROM loom_dead_letters l
					WHERE l.service=$1 AND l.runner='retry'))
			ON CONFLICT DO NOTHING RETURNING process, event_key`, c.reg.Service, p.Name, c.workflowNow())
		if err != nil {
			return nil, err
		}
		of, err := collectRows(rows, scanDelivery)
		if err != nil {
			return nil, err
		}
		adopted = append(adopted, of...)
	}
	return adopted, nil
}

// parkedDeliveries are those of the open deliveries that a dead letter has.
func (c *Client) parkedDeliveries(ctx context.Context, open map[string]bool) (map[string]bool, error) {
	rows, err := c.db.Query(ctx, `
		SELECT runner, coalesce(CASE WHEN runner='retry' THEN `+c.letterRetryKey()+` END, ''), coalesce(`+c.letterKey()+`, ''), `+c.letterEventSQL()+`
		FROM loom_dead_letters WHERE service=$1 AND (runner LIKE 'process:%' OR runner='retry')`, c.reg.Service)
	if err != nil {
		return nil, err
	}
	type letter struct {
		delivery
		evt letterEvent
	}
	var letters []letter
	if _, err = collectRows(rows, func(row ScanRow) (struct{}, error) {
		var runner, retryKey, key string
		var l letter
		if err := l.evt.scan(row, &runner, &retryKey, &key); err != nil {
			return struct{}{}, err
		}
		l.process = strings.TrimPrefix(runner, "process:")
		if runner == "retry" {
			of := retryDelivery(retryKey)
			if of == nil {
				return struct{}{}, nil
			}
			l.delivery, key = *of, of.key()
		}
		if !open[l.process+"/"+key] { // so also if a letter names what is no event
			return struct{}{}, nil
		}
		letters = append(letters, l)
		return struct{}{}, letters[len(letters)-1].readKey(key)
	}); err != nil {
		return nil, err
	}
	parked := map[string]bool{}
	for _, l := range letters {
		if err := c.askLog(ctx, c.db, &l.delivery, l.evt); err != nil {
			return nil, err
		}
		if !l.itself { // else the log's event of that number has no letter
			parked[l.process+"/"+l.key()] = true
		}
	}
	return parked, nil
}

// unrecordedDeliveriesSQL answers process, event_key and version of the unfinished
// deliveries of the service $1 that have no row in loom_delivery_versions, since
// they began before versions or with a process that declares none. They are those
// that left a trace, as for adoptDeliveries and foreignDelivery:
//
//   - a dead letter. One of a ReplayProcess is a new pass, and has no version.
//     One of a retry names its delivery in the column retry_key, if any (storedRetryDelivery).
//   - a retry that waits, by its key and whatever its record says.
//   - an effect, if nothing finished the delivery: the checkpoint has not passed
//     the event, or one from another service has no receipt (receiptBit).
//
// A delivery can have several, and counts once. All are read as an effect's scope,
// "process:<name>/<service>:<global_seq>".
func (c *Client) unrecordedDeliveriesSQL() string {
	return `
	SELECT process, event_key, version FROM (
		SELECT substr(scope, 9, strpos(scope, '/') - 9) AS process, substr(scope, strpos(scope, '/') + 1) AS event_key, max(version) AS version
		FROM (
			SELECT runner || '/' || event_key AS scope,
				coalesce((SELECT max(definition_version) FROM loom_effects f WHERE f.service=$1 AND f.scope=l.runner || '/' || l.event_key), said, 1) AS version
			FROM (SELECT runner, ` + c.letterKey() + ` AS event_key, ` + c.versionIn(`envelope`, `delivery_version`) + ` AS said FROM loom_dead_letters
				WHERE service=$1 AND runner LIKE 'process:%' AND runner NOT LIKE '% (replay)') l
			WHERE event_key IS NOT NULL
			UNION ALL
			SELECT substr(retry_key, 12), 1 FROM (SELECT ` + c.letterRetryKey() + ` AS retry_key FROM loom_dead_letters WHERE service=$1 AND runner='retry') l
			WHERE retry_key IS NOT NULL
			UNION ALL
			SELECT substr(key, 12), coalesce((SELECT max(definition_version) FROM loom_effects f WHERE f.service=$1 AND f.scope=substr(t.key, 12)), ` + c.versionIn(`command`, `version`) + `, 1) FROM loom_timers t
			WHERE service=$1 AND ` + isRetry + ` AND ` + c.retryNamed(`key`) + ` IS NOT NULL
			UNION ALL
			SELECT scope, version FROM (
				SELECT scope, version, process, event_key, rtrim(source, ':') AS source,
				       CAST('0' || substr(event_key, length(source) + 1) AS bigint) AS seq
				FROM (
					SELECT scope, coalesce(max(definition_version), 1) AS version, substr(scope, 9, strpos(scope, '/') - 9) AS process,
					       substr(scope, strpos(scope, '/') + 1) AS event_key, rtrim(substr(scope, strpos(scope, '/') + 1), '0123456789') AS source
					FROM loom_effects WHERE service=$1 AND scope LIKE 'process:%/%' GROUP BY scope
				) keyed
			) e
			WHERE CASE WHEN source=$1
				THEN seq > coalesce((SELECT global_seq FROM loom_checkpoints c WHERE c.service=$1 AND c.runner='process:' || e.process), 0)
					AND EXISTS (SELECT 1 FROM loom_events v WHERE v.service=$1 AND v.global_seq=e.seq)
				ELSE NOT EXISTS (SELECT 1 FROM loom_dedup d WHERE d.service=$1 AND d.process=e.process AND d.event_key=e.event_key)
					AND NOT EXISTS (SELECT 1 FROM loom_dedup_blocks b WHERE b.service=$1 AND b.process=e.process AND b.source=e.source
						AND e.seq > 0 AND b.block=(e.seq - 1) / 63 AND (b.mask & (1::bigint << ((e.seq - 1) % 63)::int)) <> 0)
				END
		) traces GROUP BY scope
	) begun
	WHERE NOT EXISTS (SELECT 1 FROM loom_delivery_versions r WHERE r.service=$1 AND r.process=begun.process AND r.event_key=begun.event_key)`
}

// foreignDelivery is what the store knows of a delivery from another service.
type foreignDelivery struct {
	done    bool   // the bus is done with it: it, or anything with its number, was settled, or it was dismissed
	own     bool   // and that is so for this very event: see receivedSQL
	version int    // 0 if none is recorded
	armed   []byte // the record of the durable retry with its number, if one waits: see leavesToRetry
	traced  bool   // it began before versions were recorded
	left    bool   // the process has an open row of some event of another service: only openForeign asks
}

// foreignDelivery reads it in one statement. A retry that settles the delivery writes the
// receipt and deletes its timer in one transaction, and between two statements neither would be seen.
func (c *Client) foreignDelivery(ctx context.Context, p *ReactorDef, d delivery) (f foreignDelivery, err error) {
	return c.readForeign(ctx, p, d, `false`)
}

// openForeign is foreignDelivery for an event that the process does not react to. If it
// declares no version, the same statement says when that need not be asked any more.
func (c *Client) openForeign(ctx context.Context, p *ReactorDef, d delivery) (f foreignDelivery, err error) {
	if p.Version != 0 {
		return c.foreignDelivery(ctx, p, d)
	}
	noted := c.deliveries.mayBeForeign(p.Name)
	if noted == 0 {
		return f, nil
	}
	f, err = c.readForeign(ctx, p, d, `EXISTS (SELECT 1 FROM loom_delivery_versions WHERE service=$1 AND process=$2 AND version > 0
			AND rtrim(event_key, '0123456789') <> $1::text || ':')`)
	if err == nil && !f.left {
		c.deliveries.noneForeign(p.Name, noted)
	}
	return f, err
}

func (c *Client) readForeign(ctx context.Context, p *ReactorDef, d delivery, left string) (f foreignDelivery, err error) {
	source, block, mask := receiptBit(d.key())
	scope := d.scope()
	args := []any{c.reg.Service, d.process, d.key(), source, block, mask, retryTimerType + ":" + scope, d.event}
	traced := `false`
	if p.Version > 1 {
		args = append(args, scope)
		traced = `(EXISTS (SELECT 1 FROM loom_effects WHERE service=$1 AND scope=$9)
			OR EXISTS (SELECT 1 FROM loom_timers WHERE service=$1 AND key=$7 AND ` + isRetry + `)
			OR ` + c.letterNamesSQL() + `)`
	}
	err = c.db.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM loom_dedup WHERE service=$1 AND process=$2 AND event_key=$3 AND NOT dismissed)
			OR EXISTS (SELECT 1 FROM loom_dedup_blocks WHERE service=$1 AND process=$2 AND source=$4 AND block=$5 AND (mask & $6::bigint)<>0),
		`+receivedSQL(d, 2, 3, 8, 4, 5, 6)+`,
		coalesce((SELECT version FROM loom_delivery_versions WHERE service=$1 AND process=$2 AND event_key=$3), 0),
		(SELECT command FROM loom_timers WHERE service=$1 AND key=$7 AND `+isRetry+`), `+traced+`, `+left, args...).
		Scan(&f.done, &f.own, &f.version, &f.armed, &f.traced, &f.left)
	f.done = f.done || f.own
	if d.itself {
		f.version, f.traced = 0, false // of the log's event of that number
	}
	return f, err
}

// finishForeign writes the receipt of a delivery from another service, unless the
// commands of the reaction took it along, and removes the row if there is one.
func (c *Client) finishForeign(ctx context.Context, a *attempt) error {
	if a.settled {
		return nil
	}
	a.mu.Lock()
	listed := a.listed
	a.mu.Unlock()
	if a.version == 0 && !listed {
		return a.receive(ctx, c.db)
	}
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := a.settle(ctx, tx); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	a.over()
	return nil
}

// finishLogged moves the checkpoint past a delivery that is over, and removes its
// row with that. If the checkpoint was no longer where the runner left it, the row
// stays: the event may be another leader's now.
//
// An attempt that wrote the row deletes it if nobody else had it: whoever leaves a dead
// letter or a retry of the delivery has changed the row (attempt.holds), and waits for
// this transaction or is waited for. Otherwise the row is settled, and stays while one
// of those names it. If the delivery was moved a moment ago the row stays too: then a
// letter has it. An attempt without a row writes one if a letter or a retry is there,
// which would run the delivery again.
//
// An attempt without a row, at an event that nobody tried before, does all that in the
// statement that moves the checkpoint: that one misses if another leader has come to the event.
//
// If the checkpoint cannot be moved, since another leader is here or the store failed,
// the delivery is settled all the same (settleMissed): what the
// reaction did stands. A client that is being closed waits for the checkpoint (processStep). If the store does not take that either, the event is tried again, at the
// version of its row.
func (c *Client) finishLogged(ctx context.Context, pos *runnerPos, a *attempt) (moved bool, err error) {
	if a.version == 0 && !a.settled && !a.tried {
		moved, err = c.persistBy(ctx, c.db, pos, a.seq, passUntouched)
	} else {
		moved, err = c.passLogged(ctx, pos, a)
	}
	if moved || a.settled {
		return moved, err
	}
	if missed := c.settleMissed(ctx, a); missed != nil {
		c.log.WarnContext(ctx, "a delivery has finished, and the store cannot say so: the next leader runs it again", "process", a.process,
			"event", a.key(), "error", missed)
	}
	return false, err
}

// settleMissed records that the attempt has finished its delivery, where the checkpoint
// could not be moved with that. No other leader runs it again then, nor a letter or a
// retry that one has left meanwhile.
func (c *Client) settleMissed(ctx context.Context, a *attempt) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.stopGrace)
	defer cancel()
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	passed, err := c.lockCheckpoint(ctx, tx, a.process)
	if err != nil {
		return err
	}
	if passed >= a.seq {
		err = c.closeLogged(ctx, tx, a)
	} else {
		// The row of an attempt that has one is there still, or it has lost.
		sql := `UPDATE loom_delivery_versions SET version=-version WHERE service=$1 AND process=$2 AND event_key=$3 AND version=$4`
		args := []any{c.reg.Service, a.process, a.key(), max(a.version, 1)}
		if a.version == 0 {
			sql = `INSERT INTO loom_delivery_versions (service, process, event_key, version, began_at) VALUES ($1,$2,$3,-$4::int,$5)
				ON CONFLICT (service, process, event_key) DO UPDATE SET version=EXCLUDED.version WHERE loom_delivery_versions.version=$4::int`
			args = append(args, c.workflowNow())
		}
		if _, err = tx.Exec(ctx, sql, args...); err == nil {
			err = c.touchCheckpoint(ctx, tx, a.delivery) // the next leader finds the row by that
		}
		if err == nil {
			err = a.unlist(ctx, tx)
		}
	}
	if err == nil {
		err = tx.Commit(ctx)
	}
	if err == nil {
		a.over()
	}
	return err
}

// passLogged moves the checkpoint and closes the delivery, in one transaction.
func (c *Client) passLogged(ctx context.Context, pos *runnerPos, a *attempt) (moved bool, err error) {
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	if a.fresh {
		// Another leader may have left a letter of the delivery that knows no row of it.
		if moved, err = c.persistBy(ctx, tx, pos, a.seq, passUntouched); err != nil {
			return false, err
		}
		a.fresh = moved
	}
	if !moved {
		if moved, err := c.persist(ctx, tx, pos, a.seq); err != nil || !moved {
			return false, err
		}
	}
	if err := c.closeLogged(ctx, tx, a); err != nil {
		pos.forget() // persist took the row for written
		return false, err
	}
	if err := tx.Commit(ctx); err != nil {
		pos.forget()
		return false, err
	}
	a.over()
	c.deliveries.forget(a.delivery)
	return true, nil
}

func (c *Client) closeLogged(ctx context.Context, tx Tx, a *attempt) error {
	if err := a.unlist(ctx, tx); err != nil {
		return err
	}
	args := []any{c.reg.Service, a.process, a.key(), max(a.version, 1)}
	if a.fresh {
		tag, err := tx.Exec(ctx, `DELETE FROM loom_delivery_versions WHERE service=$1 AND process=$2 AND event_key=$3 AND version IN ($4::int, -$4::int) AND began_at=$5`,
			append(args, a.began)...)
		if err != nil || tag.RowsAffected() > 0 {
			return err
		}
	}
	if !a.settled {
		tag, err := tx.Exec(ctx, `UPDATE loom_delivery_versions SET version=-version WHERE service=$1 AND process=$2 AND event_key=$3 AND version=$4`, args...)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 && a.version == 0 {
			// A redrive or a retry may write its row at version 1 just now: it is settled too.
			if _, err := tx.Exec(ctx, `
				INSERT INTO loom_delivery_versions (service, process, event_key, version, began_at)
				SELECT $1::text, $2::text, $3::text, -1, $4::timestamptz WHERE `+c.letterNamesSQL()+`
					OR EXISTS (SELECT 1 FROM loom_timers WHERE service=$1::text AND key='`+retryTimerType+`:process:' || $2::text || '/' || $3::text AND `+isRetry+`)
				ON CONFLICT (service, process, event_key) DO UPDATE SET version=EXCLUDED.version WHERE loom_delivery_versions.version=1`,
				c.reg.Service, a.process, a.key(), c.workflowNow()); err != nil {
				return err
			}
		}
	}
	return c.dropPassed(ctx, tx, a.process, a.seq)
}
