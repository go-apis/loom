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
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
)

// The version of a delivery (ADR 0022): of the reaction of one process to one
// event, with its effects, retries and dead letter. loom_delivery_versions has a
// row for each unfinished delivery of a process that declares @v.
//
//   - beginDelivery writes it before the reaction, and never changes one that is
//     there. So a retry, a crash, a dead letter and a redrive all go on with the
//     reaction that the delivery began with, which finds the effects it left.
//   - The write that finishes the delivery removes it: the checkpoint, the
//     receipt of a foreign event, the end of a retry or a redrive, a dismissal.
//     A dismissal before the checkpoint has passed the event leaves a mark in
//     its place (endDismissed), since a later build would begin the event anew.
//   - The effects of a delivery keep its version (loom_effects), so that a fork's
//     copy of it is at that version too and finds them (ForkStream).
//   - A version that no reaction of the build fits runs nothing. The delivery
//     becomes a dead letter (holdDelivery) and keeps its row, for a redrive on
//     a build that has the version, or as another one (workflow_redrive.go).
//   - A new leader reads the rows before its processes step (resumeDeliveries).
//     Only so does it learn of a delivery whose event the build no longer
//     subscribes to: the walk over the log would pass it.
//
// A process that declares no version writes no row, and is version 1 to the
// rows that another build left.

// dismissedDelivery is the version that a dismissed delivery is left with until
// the checkpoint of its process has passed the event. No reaction has it.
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

// noReaction is the failure of a delivery that no reaction fits.
func (c *Client) noReaction(process string, version int) *WorkflowFailure {
	has := "this build has no process " + process
	if p := c.process(process); p != nil {
		has = fmt.Sprintf("this build carries %s at %v", process, p.carriedReactions())
	}
	return &WorkflowFailure{
		Class: FailureDependency, Code: NoWorkflowHandler, Owner: LoopParkedOwner,
		Remedy: fmt.Sprintf("%s: deploy a build that carries version %d, then redrive the dead letter, or redrive it as another version", has, version),
	}
}

// beginDelivery answers the reaction that a delivery runs with, and records its
// version first if the process declares any. The version is that of the row if
// there is one, else begins, and 0 for that is a new delivery. at is nil if
// no reaction fits, and with dismissedDelivery if it was dismissed.
func (c *Client) beginDelivery(ctx context.Context, p *ReactorDef, d delivery, begins int) (at *ReactorDef, version int, err error) {
	if p.Version == 0 {
		if begins == 0 {
			return p, 0, nil
		}
		return p.reactionAt(begins), begins, nil
	}
	if begins == 0 {
		begins = p.Version
	}
	if err := c.keepVersionFloor(ctx); err != nil {
		return nil, 0, err
	}
	err = c.db.QueryRow(ctx, `
		INSERT INTO loom_delivery_versions (service, process, event_key, version, began_at) VALUES ($1,$2,$3,$4,$5)
		ON CONFLICT (service, process, event_key) DO UPDATE SET version = loom_delivery_versions.version
		RETURNING version`,
		c.reg.Service, d.process, d.key(), begins, c.workflowNow()).Scan(&version)
	if err != nil {
		return nil, 0, fmt.Errorf("loom: recording the version of a delivery to %s: %w", p.Name, err)
	}
	return p.reactionAt(version), version, nil
}

// endDelivery removes the version of a delivery. Call it in the transaction that
// finishes the delivery.
func (c *Client) endDelivery(ctx context.Context, q executor, d delivery) error {
	_, err := q.Exec(ctx, `DELETE FROM loom_delivery_versions WHERE service=$1 AND process=$2 AND event_key=$3`,
		c.reg.Service, d.process, d.key())
	return err
}

// endDismissed is endDelivery for a dismissal. Nobody finished the reaction, so
// if the checkpoint is still before the event the row becomes the mark that a
// later build passes the event by. It takes the checkpoint's row first: a leader
// that passes the event meanwhile either has done so, and there is no mark, or
// finds the mark (dropDismissed).
func (c *Client) endDismissed(ctx context.Context, tx Tx, d delivery) error {
	if d.service != c.reg.Service {
		return c.endDelivery(ctx, tx, d) // it has a receipt
	}
	var passed int64
	err := tx.QueryRow(ctx, `SELECT global_seq FROM loom_checkpoints WHERE service=$1 AND runner=$2 FOR UPDATE`,
		c.reg.Service, "process:"+d.process).Scan(&passed)
	if err != nil && !errors.Is(err, ErrNoRows) {
		return err
	}
	if d.seq <= passed {
		return c.endDelivery(ctx, tx, d)
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO loom_delivery_versions (service, process, event_key, version, began_at) VALUES ($1,$2,$3,$4,$5)
		ON CONFLICT (service, process, event_key) DO UPDATE SET version = EXCLUDED.version`,
		c.reg.Service, d.process, d.key(), dismissedDelivery, c.workflowNow())
	return err
}

// dropDismissed removes the marks of dismissed deliveries that the checkpoint of
// their process has passed. It asks the store once for each delivery that a dead
// letter had when this leader read the rows, since that may be dismissed later.
// What it cannot know of, the next leader removes (resumeDeliveries).
func (c *Client) dropDismissed(ctx context.Context, process string, passed int64) error {
	o := &c.deliveries
	o.mu.Lock()
	defer o.mu.Unlock()
	for id, open := range o.local {
		if !open.parked || open.dropped || open.process != process || open.seq > passed {
			continue
		}
		if _, err := c.db.Exec(ctx, `DELETE FROM loom_delivery_versions WHERE service=$1 AND process=$2 AND event_key=$3 AND version=$4`,
			c.reg.Service, process, open.key(), dismissedDelivery); err != nil {
			return err
		}
		open.dropped = true
		o.local[id] = open
	}
	return nil
}

// markDelivery notes in the envelope of a dead letter which version its delivery
// was at. The row in loom_delivery_versions goes when the delivery finishes, and
// another letter of it may still be there (startedAt). An older Loom ignores it.
func markDelivery(raw []byte, version int) []byte {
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

// startedAt is the version of a delivery that may have no row any more, since
// another run of it finished: that of its effects, which a move to another version
// takes along, else what its letter or retry says, else 0.
func (c *Client) startedAt(ctx context.Context, d delivery, said int) (version int, err error) {
	err = c.db.QueryRow(ctx, `SELECT coalesce(max(definition_version), $3::int) FROM loom_effects WHERE service=$1 AND scope=$2`,
		c.reg.Service, "process:"+d.process+"/"+d.key(), said).Scan(&version)
	return version, err
}

// deliveryVersion is the recorded version of a delivery, or 0.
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
	err := tx.QueryRow(ctx, `SELECT version FROM loom_delivery_versions WHERE service=$1 AND process=$2 AND event_key=$3 FOR UPDATE`,
		c.reg.Service, d.process, d.key()).Scan(&recorded)
	if errors.Is(err, ErrNoRows) {
		return nil // whoever asks has read the row, so another finished the delivery since
	}
	if err != nil {
		return err
	}
	if recorded == dismissedDelivery {
		return nil // held by another, and dismissed since the caller read the row
	}
	var parked bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM loom_dead_letters
		WHERE service=$1 AND runner=$2 AND envelope->>'service'=$3 AND (envelope->>'global_seq')::bigint=$4)`,
		c.reg.Service, "process:"+d.process, d.service, d.seq).Scan(&parked); err != nil || parked {
		return err
	}
	failure := c.noReaction(d.process, version)
	failureRaw, err := workflowFailureJSON(failure)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO loom_dead_letters (service, runner, envelope, error, attempts, workflow_failure) VALUES ($1,$2,$3,$4,$5,$6)`,
		c.reg.Service, "process:"+d.process, markDelivery(raw, version), failure.Error(), attempts, failureRaw); err != nil {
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
// was parked for another failure. It answers that failure.
func (c *Client) holdLetter(ctx context.Context, id int64, d delivery, version int, raw []byte) error {
	failure := c.noReaction(d.process, version)
	failureRaw, err := workflowFailureJSON(failure)
	if err != nil {
		return err
	}
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	tag, err := tx.Exec(ctx, `UPDATE loom_dead_letters SET error=$3, workflow_failure=$4
		WHERE service=$1 AND id=$2 AND coalesce(workflow_failure->>'code', '') <> $5`,
		c.reg.Service, id, failure.Error(), failureRaw, NoWorkflowHandler)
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
	var of struct {
		Aggregate string    `json:"aggregate_type"`
		Namespace string    `json:"namespace"`
		ID        uuid.UUID `json:"aggregate_id"`
	}
	_ = json.Unmarshal(raw, &of)
	return ChildRef{of.Aggregate, of.Namespace, of.ID}
}

// openDeliveries is what this instance knows of the rows without asking.
type openDeliveries struct {
	mu sync.Mutex
	// term is the lease that local was read under, counted from 1 (leaderFlag.term)
	term int64
	// forked is the last fork's copy of an event that local is known to cover
	forked int64
	// local are the deliveries of this service's events that the checkpoint of
	// their process has not passed. Only the leader has any.
	local map[string]openDelivery
	// foreign are the processes that may have an open delivery from another
	// service. Their consumers ask for its version also if they declare none.
	foreign map[string]bool
}

type openDelivery struct {
	delivery
	version int
	parked  bool // a dead letter has it, or had it until it was dismissed: the process passes it
	dropped bool // there is no mark of a dismissal, and will be none
}

func (o *openDeliveries) find(d delivery) (openDelivery, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	open, ok := o.local[d.process+"/"+d.key()]
	return open, ok
}

func (o *openDeliveries) forget(d delivery) {
	o.mu.Lock()
	defer o.mu.Unlock()
	delete(o.local, d.process+"/"+d.key())
}

func (o *openDeliveries) mayBeForeign(process string) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.foreign[process]
}

func (o *openDeliveries) expectForeign(process string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.foreign == nil {
		o.foreign = map[string]bool{}
	}
	o.foreign[process] = true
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
		if err := c.resumeDeliveries(ctx); err != nil && ctx.Err() == nil {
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
// time comes. A delivery from another service does when the bus delivers it
// again, since nobody else has the event.
func (c *Client) resumeDeliveries(ctx context.Context) error {
	o := &c.deliveries
	o.mu.Lock()
	defer o.mu.Unlock()
	term := c.leader.term.Load() + 1
	if o.term == term {
		return nil
	}
	if err := c.readDeliveries(ctx, o); err != nil {
		return err
	}
	o.term = term
	return nil
}

// resumeForks reads the open deliveries again if a fork's copy is among the
// events that a process is about to walk. A fork can come at any time of a lease,
// and its copies have open deliveries at the versions of their effects. The
// events were read before, so the store has the rows of all of them by now.
func (c *Client) resumeForks(ctx context.Context, events []*Event) error {
	var last int64
	for _, evt := range events {
		if strings.HasPrefix(evt.Meta.CausationID, forkCause) {
			last = evt.GlobalSeq
		}
	}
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

// readDeliveries is resumeDeliveries without the question whether it is due. The
// caller has the lock.
func (c *Client) readDeliveries(ctx context.Context, o *openDeliveries) error {
	if err := c.adoptDeliveries(ctx); err != nil {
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
		       EXISTS (SELECT 1 FROM loom_timers t WHERE t.service=$1 AND t.key='`+retryTimerType+`:process:' || v.process || '/' || v.event_key)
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
	local, foreign := map[string]openDelivery{}, map[string]bool{}
	var parked map[string]bool
	if len(open) > 0 {
		if parked, err = c.parkedDeliveries(ctx); err != nil {
			return err
		}
	}
	for _, d := range open {
		id := d.process + "/" + d.key()
		p := c.process(d.process)
		switch {
		case d.service != c.reg.Service:
			foreign[d.process] = true
		case d.version == dismissedDelivery && d.seq > d.passed:
			local[id] = openDelivery{delivery: d.delivery, parked: true}
		case d.waits:
		case d.seq <= d.passed:
			if !parked[id] {
				// Finished by a leader that had lost the lease meanwhile, or
				// by an older Loom, which knows no versions. Or dismissed.
				if err := c.endDelivery(ctx, c.db, d.delivery); err != nil {
					return err
				}
			}
		case parked[id]:
			local[id] = openDelivery{delivery: d.delivery, version: d.version, parked: true}
		case p != nil && p.reactionAt(d.version) != nil:
			local[id] = openDelivery{delivery: d.delivery, version: d.version}
		case p == nil && !c.holdsRemovedLoops():
			c.log.WarnContext(ctx, "delivery to a process that this build does not have; without a generation a newer build may have it", "process", d.process, "event", d.key(), "version", d.version)
		default:
			held, err := c.holdLogged(ctx, d.delivery, d.version)
			if err != nil {
				return err
			}
			if held {
				local[id] = openDelivery{delivery: d.delivery, version: d.version, parked: true}
			}
		}
	}
	for process := range o.foreign {
		foreign[process] = true
	}
	o.local, o.foreign = local, foreign
	return nil
}

// holdLogged is holdDelivery for an event of this service's log. If the event
// is there no more, nothing is left to react to.
func (c *Client) holdLogged(ctx context.Context, d delivery, version int) (held bool, err error) {
	events, err := c.queryEvents(ctx, c.db, `
		SELECT global_seq, namespace, aggregate_type, aggregate_id, version, type, schema_version, at, correlation_id, causation_id, actor, `+eventPayloadSQL+`
		FROM loom_events WHERE service=$1 AND global_seq=$2`, c.reg.Service, d.seq)
	if err != nil {
		return false, err
	}
	if len(events) == 0 {
		return false, c.endDelivery(ctx, c.db, d)
	}
	return true, c.holdDeliveryNow(ctx, d, version, c.undecodedEnvelope(ctx, events[0]), 0)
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
		if p := c.process(d.process); version == 0 || p != nil && p.reactionAt(version) != nil {
			continue
		}
		if _, err := c.holdLogged(ctx, d, version); err != nil {
			return err
		}
	}
	return nil
}

// undecodedEnvelope is sealedEnvelope for an event as the log has it. The build
// may not know its type, and then its @pii fields were never opened.
func (c *Client) undecodedEnvelope(ctx context.Context, evt *Event) []byte {
	stored := *evt
	stored.Data = json.RawMessage(evt.raw)
	raw := c.sealedEnvelope(ctx, c.db, &stored)
	if c.reg.eventDef(evt.Type) == nil {
		return markSealed(raw, sealedWhen{seq: evt.GlobalSeq, at: evt.At})
	}
	return raw
}

// adoptDeliveries records the version of what is under way without one: a delivery
// that the checkpoint has not passed, and that left an effect or a dead letter.
// It is the version of its effects, and 1 if they have none, as those from before
// versions were.
//
// An effect of a fork's copy is a copy itself, and a trace all the same: the
// reaction has to find it, or it makes the call that the source has made.
func (c *Client) adoptDeliveries(ctx context.Context) error {
	for _, p := range c.reg.Processes {
		if p.Version == 0 {
			continue
		}
		passed, err := c.readCheckpoint(ctx, "process:"+p.Name)
		if err != nil {
			return err
		}
		if _, err := c.db.Exec(ctx, `
			INSERT INTO loom_delivery_versions (service, process, event_key, version, began_at)
			SELECT e.service, $2::text, e.service || ':' || e.global_seq,
				coalesce((SELECT max(f.definition_version) FROM loom_effects f
					WHERE f.service=$1 AND f.scope='process:' || $2::text || '/' || e.service || ':' || e.global_seq), 1), $4::timestamptz
			FROM loom_events e
			WHERE e.service=$1 AND e.global_seq > $3 AND (
				EXISTS (SELECT 1 FROM loom_effects f WHERE f.service=$1 AND f.scope='process:' || $2::text || '/' || e.service || ':' || e.global_seq)
				OR e.global_seq IN (SELECT (l.envelope->>'global_seq')::bigint FROM loom_dead_letters l
					WHERE l.service=$1 AND l.runner='process:' || $2::text AND l.envelope->>'service'=$1))
			ON CONFLICT DO NOTHING`, c.reg.Service, p.Name, passed, c.workflowNow()); err != nil {
			return err
		}
	}
	return nil
}

// parkedDeliveries are the deliveries that a dead letter has.
func (c *Client) parkedDeliveries(ctx context.Context) (map[string]bool, error) {
	rows, err := c.db.Query(ctx, `
		SELECT runner, coalesce(retry_key, ''), coalesce(envelope->>'service', ''), coalesce((envelope->>'global_seq')::bigint, 0)
		FROM loom_dead_letters WHERE service=$1 AND (runner LIKE 'process:%' OR runner='retry')`, c.reg.Service)
	if err != nil {
		return nil, err
	}
	parked := map[string]bool{}
	_, err = collectRows(rows, func(row ScanRow) (struct{}, error) {
		var runner, retryKey string
		var d delivery
		if err := row.Scan(&runner, &retryKey, &d.service, &d.seq); err != nil {
			return struct{}{}, err
		}
		if runner == "retry" {
			if of := letterDelivery(runner, retryKey, nil); of != nil {
				parked[of.process+"/"+of.key()] = true
			}
			return struct{}{}, nil
		}
		parked[strings.TrimPrefix(runner, "process:")+"/"+d.key()] = true
		return struct{}{}, nil
	})
	return parked, err
}

// unrecordedDeliveriesSQL answers process, event_key and version of the unfinished
// deliveries of the service $1 that have no row in loom_delivery_versions, since
// they began before versions or with a process that declares none. They are those
// that left a trace, as for adoptDeliveries and foreignDelivery:
//
//   - a dead letter. One of a ReplayProcess is a new pass, and has no version.
//     One of a retry that could not be read names its delivery in retry_key.
//   - a retry that waits.
//   - an effect, if nothing finished the delivery: the checkpoint has not passed
//     the event, or one from another service has no receipt (receiptBit).
//
// A delivery can have several, and counts once. All are read as an effect's scope,
// "process:<name>/<service>:<global_seq>".
const unrecordedDeliveriesSQL = `
	SELECT process, event_key, version FROM (
		SELECT substr(scope, 9, strpos(scope, '/') - 9) AS process, substr(scope, strpos(scope, '/') + 1) AS event_key, max(version) AS version
		FROM (
			SELECT runner || '/' || (envelope->>'service') || ':' || coalesce(envelope->>'global_seq', '0') AS scope,
				coalesce((SELECT max(definition_version) FROM loom_effects f WHERE f.service=$1 AND f.scope=l.runner || '/' || (l.envelope->>'service') || ':' || coalesce(l.envelope->>'global_seq', '0')), (envelope->>'delivery_version')::int, 1) AS version
			FROM loom_dead_letters l
			WHERE service=$1 AND runner LIKE 'process:%' AND runner NOT LIKE '% (replay)' AND envelope->>'service' <> ''
			UNION ALL
			SELECT substr(retry_key, 12), 1 FROM loom_dead_letters
			WHERE service=$1 AND runner='retry' AND retry_key LIKE '` + retryTimerType + `:process:%/%'
			UNION ALL
			SELECT substr(key, 12), coalesce((SELECT max(definition_version) FROM loom_effects f WHERE f.service=$1 AND f.scope=substr(t.key, 12)), (command->>'version')::int, 1) FROM loom_timers t
			WHERE service=$1 AND command_type='` + retryTimerType + `' AND key LIKE '` + retryTimerType + `:process:%/%'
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

// foreignDelivery is what the store knows of a delivery from another service.
type foreignDelivery struct {
	done    bool
	version int  // 0 if none is recorded
	traced  bool // it began before versions were recorded
}

// foreignDelivery reads it in one statement, which is alreadyProcessed's for a
// process without versions.
func (c *Client) foreignDelivery(ctx context.Context, p *ReactorDef, d delivery) (f foreignDelivery, err error) {
	source, block, mask := receiptBit(d.key())
	args := []any{c.reg.Service, d.process, d.key(), source, block, mask}
	traced := `false`
	if p.Version > 1 {
		scope := "process:" + d.process + "/" + d.key()
		args = append(args, scope, retryTimerType+":"+scope, "process:"+d.process, d.service, d.seq)
		traced = `(EXISTS (SELECT 1 FROM loom_effects WHERE service=$1 AND scope=$7)
			OR EXISTS (SELECT 1 FROM loom_timers WHERE service=$1 AND key=$8)
			OR EXISTS (SELECT 1 FROM loom_dead_letters WHERE service=$1 AND runner=$9 AND envelope->>'service'=$10 AND (envelope->>'global_seq')::bigint=$11))`
	}
	err = c.db.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM loom_dedup WHERE service=$1 AND process=$2 AND event_key=$3)
			OR EXISTS (SELECT 1 FROM loom_dedup_blocks WHERE service=$1 AND process=$2 AND source=$4 AND block=$5 AND (mask & $6::bigint)<>0),
		coalesce((SELECT version FROM loom_delivery_versions WHERE service=$1 AND process=$2 AND event_key=$3), 0), `+traced, args...).
		Scan(&f.done, &f.version, &f.traced)
	return f, err
}

// finishForeign writes the receipt of a delivery from another service and, if
// its version is recorded, removes that with it.
func (c *Client) finishForeign(ctx context.Context, d delivery, recorded bool) error {
	if !recorded {
		return c.markProcessed(ctx, d.process, d.key())
	}
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := c.markProcessedOn(ctx, tx, d.process, d.key()); err != nil {
		return err
	}
	if err := c.endDelivery(ctx, tx, d); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// finishLogged moves the checkpoint past a delivery that finished, and removes
// its version with that. If the checkpoint was no longer where the runner left
// it, the version stays: the event may be another leader's now.
func (c *Client) finishLogged(ctx context.Context, pos *runnerPos, d delivery) (bool, error) {
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	if moved, err := c.persist(ctx, tx, pos, d.seq); err != nil || !moved {
		return false, err
	}
	if err = c.endDelivery(ctx, tx, d); err == nil {
		err = tx.Commit(ctx)
	}
	if err != nil {
		pos.forget() // persist took the row for written
		return false, err
	}
	c.deliveries.forget(d)
	return true, nil
}
