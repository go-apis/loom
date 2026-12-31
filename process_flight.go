package loom

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"

	"github.com/go-apis/loom/internal/retry"
)

// A process that Config.ProcessConcurrency names reacts to the events of
// independent instances at once. Its step reads the log, queues what the
// process subscribes to, and starts a reaction for the oldest unfinished
// event of each instance, while the process has a slot free (processSlots).
// The reactions run on goroutines of their own and outlive the step, so a
// slow one holds up its own instance alone. One that ends records it and
// wakes the runner.
//
// An event is finished once it was reacted to or parked. One that waits for a
// durable retry (retry.go) is not: its instance waits with it, on no slot, and
// the flight fires the retry itself. The timer runner leaves those rows alone
// (leaveFlightRetries), so that they keep to the order and to the bound.
//
// Parity with runner_checkpoint.go: the row still only holds a sequence S
// such that every subscribed event at or before S was handled, which here is
// just short of the oldest unfinished event. What was finished past S is
// kept beside it (flightAhead), and an event that is parked is recorded there
// in the transaction that writes its dead letter (parkItem), so that a restart neither skips the
// unfinished events nor delivers the finished ones again. That record counts
// only for the S it was written with: whoever moves the row, a rewind
// included, voids it. The process itself does not, once it is no longer
// concurrent: it passes over what is finished, and keeps the record until it is
// past it (persistProcess).
//
// An instance is held up for as long as its oldest event is, and its events
// may pile up without end. Only the first of them are held; past those the
// flight remembers where the instance goes on, and reads the rest from its
// stream once it gets there. So a pile costs no memory, takes one entry in
// the record, and never stops the flight from reading on to other instances.
//
// Steps and reactions that end take turns on the position's lock, which also
// guards the flight. No reaction holds it while it reacts.

const (
	// flightDepth is how many events of one instance are held, and flightHeld
	// how many of all: past that an instance holds only its oldest.
	flightDepth = 16
	flightHeld  = 4096
	// flightReady is how many instances may stand ready for a slot before
	// the flight stops reading for more.
	flightReady = logBatch
	// flightInstances bounds the instances with an unfinished event. Only
	// waits for a retry get there, because those take no slot.
	flightInstances = 4096
	// flightWaitMax caps the wait before an event that could be neither
	// handled nor parked is tried again, and before a durable retry is looked
	// at again: an operator may have changed it.
	flightWaitMax = 30 * time.Second
)

// processSlots bounds the reactions of one process that run at once on this
// client, whatever delivers them: the log, a durable retry, the bus, a
// redrive or a replay. A nil one bounds nothing.
type processSlots struct {
	taken  chan struct{}
	flight atomic.Pointer[processFlight] // waits for a slot by being woken
}

// newProcessSlots checks Config.ProcessConcurrency, and refuses an entry that
// would do nothing or bound nothing.
func newProcessSlots(reg *Registry, limits map[string]int) (map[string]*processSlots, error) {
	slots := make(map[string]*processSlots, len(limits))
	for name, n := range limits {
		if !slices.ContainsFunc(reg.Processes, func(p *ReactorDef) bool { return p.Name == name }) {
			return nil, fmt.Errorf("loom: Config.ProcessConcurrency names process %q, which the registry does not declare", name)
		}
		if n < 1 {
			return nil, fmt.Errorf("loom: Config.ProcessConcurrency[%q] is %d: it must be at least 1", name, n)
		}
		slots[name] = &processSlots{taken: make(chan struct{}, n)}
	}
	return slots, nil
}

// take waits for a slot.
func (s *processSlots) take(ctx context.Context) error {
	if s == nil {
		return nil
	}
	select {
	case s.taken <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// try takes a slot if one is free.
func (s *processSlots) try() bool {
	if s == nil {
		return true
	}
	select {
	case s.taken <- struct{}{}:
		return true
	default:
		return false
	}
}

func (s *processSlots) give() {
	if s == nil {
		return
	}
	<-s.taken
	if f := s.flight.Load(); f != nil {
		f.wake()
	}
}

// instanceKey is what events are kept in order by.
type instanceKey struct {
	Namespace string    `json:"namespace"`
	Aggregate string    `json:"aggregate"`
	ID        uuid.UUID `json:"id"`
}

// flightItem is one subscribed event that is not finished.
type flightItem struct {
	seq      int64
	evt      *Event // nil for a stray
	epoch    uint64 // of the fan-out when evt was read: a later one voids its content
	stray    bool   // a durable retry of an event that the row says was handled
	retrying bool   // a durable retry owns it, and settles it
	failures int
	waitTill time.Time
}

// flightQueue is what one instance has unfinished, oldest first: items, then
// everything in its stream from more on.
type flightQueue struct {
	items []*flightItem
	more  flightMark
}

// flightMark is an event that is not held; zero is none.
type flightMark struct {
	seq     int64
	version int
}

// oldest is the sequence of the instance's oldest unfinished event, 0 when it
// has strays alone.
func (q *flightQueue) oldest() int64 {
	for _, it := range q.items {
		if !it.stray {
			return it.seq
		}
	}
	return q.more.seq
}

// flightAhead is what loom_checkpoints.ahead holds: every subscribed event up
// to Upto is finished, but for those of an instance in Open, from its Seq on.
// It is void unless the row is at From.
type flightAhead struct {
	From int64        `json:"from"`
	Upto int64        `json:"upto"`
	Open []flightOpen `json:"open"`
}

type flightOpen struct {
	instanceKey
	Seq int64 `json:"seq"`
}

// readAhead reads a row's ahead for the row's sequence: nil when it is empty
// or void.
func readAhead(raw string, at int64) *flightAhead {
	var past flightAhead
	if raw == "" || json.Unmarshal([]byte(raw), &past) != nil || past.From != at {
		return nil
	}
	return &past
}

// finished reports whether an event past the row's sequence is finished.
func (a *flightAhead) finished(key instanceKey, seq int64) bool {
	return a != nil && seq <= a.Upto &&
		!slices.ContainsFunc(a.Open, func(o flightOpen) bool { return o.instanceKey == key && seq >= o.Seq })
}

// processFlight is what one concurrent process has under way.
type processFlight struct {
	c     *Client
	p     *ReactorDef
	local []string
	pos   *runnerPos
	slots *processSlots

	cursor  int64 // how far the log was read
	queues  map[instanceKey]*flightQueue
	busy    map[instanceKey]bool  // a reaction runs
	upto    int64                 // the last finished event
	told    int64                 // upto as the row told
	open    map[instanceKey]int64 // Open as the row told, until the cursor is past told
	ahead   string                // the row's ahead, as last read or written
	unsaved bool                  // the row lacks something that finished
	err     error                 // of a reaction, for the next step to report
}

func (c *Client) newProcessFlight(p *ReactorDef, local []string, pos *runnerPos, slots *processSlots) *processFlight {
	f := &processFlight{c: c, p: p, local: local, pos: pos, slots: slots,
		queues: map[instanceKey]*flightQueue{}, busy: map[instanceKey]bool{}}
	slots.flight.Store(f)
	return f
}

// step is processStep for a process with a flight. It answers how many events
// it read.
func (f *processFlight) step(ctx context.Context) (n int, err error) {
	c, pos := f.c, f.pos
	c.procSteps.Add(1)
	defer c.procSteps.Add(-1)
	pos.mu.Lock()
	defer pos.mu.Unlock()
	if !c.leading() || !c.newest() {
		// What is in flight is kept: it still counts if this instance leads
		// again and nobody has moved the row (look).
		pos.forget()
		return 0, nil
	}
	pos.begin()
	if err := f.look(ctx); err != nil {
		return 0, err
	}
	if err := f.refill(ctx); err != nil {
		return 0, err
	}
	if n, err = f.read(ctx); err != nil {
		return n, err
	}
	if f.unsaved || !pos.exists || f.ahead != "" && f.done() != pos.seq {
		if err := f.save(ctx); err != nil {
			return n, err
		}
	} else {
		pos.seq = f.done() // over ignored events alone: the flusher writes it
	}
	f.launch(ctx)
	err, f.err = f.err, nil
	return n, err
}

// look reads the row when the runner does not know where it is. A row that
// is not as this instance left it starts the flight over from the row.
func (f *processFlight) look(ctx context.Context) error {
	if f.pos.known {
		return nil
	}
	var seq int64
	var ahead string
	err := f.c.db.QueryRow(ctx, `
		SELECT global_seq, ahead FROM loom_checkpoints WHERE service=$1 AND runner=$2`,
		f.c.reg.Service, f.pos.runner).Scan(&seq, &ahead)
	exists := err == nil
	if err != nil && !errors.Is(err, ErrNoRows) {
		return err
	}
	if seq != f.pos.persisted || exists != f.pos.exists || ahead != f.ahead {
		if err := f.restart(ctx, seq, ahead); err != nil {
			return err
		}
	}
	f.pos.adopt(seq, exists)
	return nil
}

// restart drops what is queued and begins at the row. Reactions that still
// run keep their instance to themselves until they end.
func (f *processFlight) restart(ctx context.Context, seq int64, ahead string) error {
	retries, err := f.c.localRetries(ctx, f.p)
	if err != nil {
		return err
	}
	f.cursor, f.upto, f.told = seq, seq, seq
	f.queues, f.open, f.unsaved = map[instanceKey]*flightQueue{}, nil, false
	f.ahead = ahead
	if ahead != "" {
		if past := readAhead(ahead, seq); past == nil {
			f.unsaved = true // void: clear it, so that it cannot come to count again
		} else {
			f.upto, f.told = past.Upto, past.Upto
			f.open = make(map[instanceKey]int64, len(past.Open))
			for _, o := range past.Open {
				f.open[o.instanceKey] = o.Seq
			}
		}
	}
	// A retry of an unfinished event is found when that is delivered. The
	// others were armed when the process was not concurrent, and nothing
	// else would fire them.
	for _, r := range retries {
		if r.seq <= seq || f.finished(r.key, r.seq) || !contains(f.local, r.typ) {
			q := f.queue(r.key)
			q.items = append(q.items, &flightItem{seq: r.seq, stray: true, retrying: true})
		}
	}
	return nil
}

func (f *processFlight) queue(key instanceKey) *flightQueue {
	q := f.queues[key]
	if q == nil {
		q = &flightQueue{}
		f.queues[key] = q
	}
	return q
}

// finished reports whether the row told that an event past it is finished.
func (f *processFlight) finished(key instanceKey, seq int64) bool {
	from, open := f.open[key]
	return seq <= f.told && !(open && seq >= from)
}

// refill reads on in the stream of each instance that got through what was
// held of it.
func (f *processFlight) refill(ctx context.Context) error {
	for key, q := range f.queues {
		if len(q.items) > 0 {
			continue
		}
		_, epoch := f.c.fan.readPosition()
		events, err := f.c.readInstance(ctx, key, q.more.version, f.cursor, f.local, flightDepth+1)
		if err != nil {
			return err
		}
		q.more = flightMark{}
		if len(events) > flightDepth {
			next := events[flightDepth]
			q.more = flightMark{next.GlobalSeq, next.Version}
			events = events[:flightDepth]
		}
		for _, evt := range events {
			q.items = append(q.items, &flightItem{seq: evt.GlobalSeq, evt: evt, epoch: epoch})
		}
		if len(events) == 0 {
			delete(f.queues, key) // no longer in the log
		}
	}
	return nil
}

// readInstance reads the subscribed events of one stream from a version on,
// up to a global sequence.
func (c *Client) readInstance(ctx context.Context, key instanceKey, from int, upto int64, types []string, limit int) ([]*Event, error) {
	in, typesArg := c.typeIn("type", 7, types)
	return c.queryEvents(ctx, c.db, `
		SELECT global_seq, namespace, aggregate_type, aggregate_id, version, type, schema_version, at, correlation_id, causation_id, actor, `+eventPayloadSQL+`
		FROM loom_events
		WHERE service=$1 AND namespace=$2 AND aggregate_type=$3 AND aggregate_id=$4
			AND version >= $5 AND global_seq <= $6 AND `+in+`
		ORDER BY version ASC
		LIMIT $8`,
		c.reg.Service, key.Namespace, key.Aggregate, key.ID, from, upto, typesArg, limit)
}

// read queues the next batch of the log, unless enough instances stand ready
// already. One batch a step: the runner steps again at once, and what was
// read starts meanwhile.
func (f *processFlight) read(ctx context.Context) (int, error) {
	if len(f.queues) >= flightInstances {
		return 0, nil
	}
	now, ready, held := time.Now(), 0, 0
	for key, q := range f.queues {
		held += len(q.items)
		if !f.busy[key] && !now.Before(q.items[0].waitTill) {
			ready++
		}
	}
	if ready >= flightReady {
		return 0, nil
	}
	_, epoch := f.c.fan.readPosition()
	events, err := f.c.readEvents(ctx, f.c.db, f.cursor, logBatch)
	if err != nil {
		return 0, err
	}
	ignored := false
	for _, evt := range events {
		f.cursor = evt.GlobalSeq
		key := instanceKey{evt.Namespace, evt.AggregateType, evt.AggregateID}
		if ignored = !contains(f.local, evt.Type); ignored || f.finished(key, evt.GlobalSeq) {
			continue
		}
		q := f.queue(key)
		switch {
		case q.more.seq != 0: // it goes on from there
		case len(q.items) >= flightDepth || held >= flightHeld && len(q.items) > 0:
			q.more = flightMark{evt.GlobalSeq, evt.Version}
		default:
			q.items = append(q.items, &flightItem{seq: evt.GlobalSeq, evt: evt, epoch: epoch})
			held++
		}
	}
	if ignored && len(events) == logBatch {
		// the cursor never goes back: what is queued would be queued again
		to, err := f.c.ignoredAhead(ctx, f.c.db, f.cursor, f.local)
		if err != nil {
			return len(events), err
		}
		f.cursor = to
	}
	if f.cursor >= f.told {
		f.open = nil
	}
	return len(events), nil
}

// done is the sequence that every subscribed event at or before is finished.
func (f *processFlight) done() int64 {
	done := f.cursor
	for _, q := range f.queues {
		if seq := q.oldest(); seq > 0 {
			done = min(done, seq-1)
		}
	}
	return done
}

// row is what the row should hold: how far everything is finished, and what is
// past it.
func (f *processFlight) row() (to int64, ahead string, err error) {
	to = f.done()
	if f.upto > to {
		past := flightAhead{From: to, Upto: f.upto, Open: []flightOpen{}}
		note := func(key instanceKey, seq int64) {
			if seq > 0 && seq <= f.upto {
				past.Open = append(past.Open, flightOpen{key, seq})
			}
		}
		for key, q := range f.queues {
			note(key, q.oldest())
		}
		// what the row told of and was not read yet is still open
		for key, seq := range f.open {
			if q := f.queues[key]; q == nil || q.oldest() == 0 {
				note(key, max(seq, f.cursor+1))
			}
		}
		slices.SortFunc(past.Open, func(a, b flightOpen) int { return cmp.Compare(a.Seq, b.Seq) })
		raw, err := json.Marshal(past)
		if err != nil {
			return 0, "", err
		}
		ahead = string(raw)
	}
	return to, ahead, nil
}

// save writes the row.
func (f *processFlight) save(ctx context.Context) error {
	to, ahead, err := f.row()
	if err != nil {
		return err
	}
	f.unsaved = true
	moved, err := passCheckpointAhead(ctx, f.c.db, f.c.reg.Service, f.pos.runner, f.pos.persisted, to, f.ahead, ahead)
	if err != nil || !moved {
		// somebody else moved the row, or it is not known: the next step
		// reads it, and saves again if it is as it was
		f.pos.forget()
		if err == nil {
			f.wake()
		}
		return err
	}
	f.pos.wrote(to)
	f.ahead, f.unsaved = ahead, false
	return nil
}

// launch starts the oldest unfinished event of every instance that has none
// running and waits for nothing, oldest first, while there are slots.
func (f *processFlight) launch(ctx context.Context) {
	if !f.pos.known {
		return // the row moved: the queues may be out of date
	}
	now := time.Now()
	var ready []instanceKey
	for key, q := range f.queues {
		if !f.busy[key] && !now.Before(q.items[0].waitTill) {
			ready = append(ready, key)
		}
	}
	slices.SortFunc(ready, func(a, b instanceKey) int {
		return cmp.Compare(f.queues[a].items[0].seq, f.queues[b].items[0].seq)
	})
	for _, key := range ready {
		if !f.slots.try() {
			return // the one that gives a slot back wakes the runner
		}
		f.busy[key] = true
		// counted from here, so that a leader yielding the lease waits for
		// it as it does for a step (election.go)
		f.c.procSteps.Add(1)
		it := f.queues[key].items[0]
		f.c.goWorker(func() { f.run(ctx, key, it) })
	}
}

// run delivers one event and records how it ended.
func (f *processFlight) run(ctx context.Context, key instanceKey, it *flightItem) {
	defer f.slots.give()
	defer f.c.procSteps.Add(-1)
	wait, err := f.deliver(ctx, key, it)

	f.pos.mu.Lock()
	defer f.pos.mu.Unlock()
	delete(f.busy, key)
	q := f.queues[key]
	if q == nil || len(q.items) == 0 || q.items[0] != it {
		return // it was parked, or the flight started over meanwhile and delivers it again if it must
	}
	if errors.Is(err, errCheckpointMoved) {
		f.wake() // the next step reads the row
		return
	}
	if err != nil {
		it.failures++
		wait = min(retry.StallBackoff(time.Second/2, it.failures), flightWaitMax)
		f.report(fmt.Errorf("event %d: %w", it.seq, err))
	}
	if wait > 0 {
		it.waitTill = time.Now().Add(wait)
		time.AfterFunc(wait, f.wake)
		return
	}
	f.finish(key, q)
	if it.stray {
		return
	}
	if err := f.save(ctx); err != nil {
		f.report(err)
	}
}

// finish takes an instance's oldest event off its queue.
func (f *processFlight) finish(key instanceKey, q *flightQueue) {
	if it := q.items[0]; !it.stray {
		f.upto = max(f.upto, it.seq)
	}
	q.items = q.items[1:]
	if len(q.items) == 0 && q.more.seq == 0 {
		delete(f.queues, key)
	}
}

// parkItem settles an event that runs by finishing it, and writing the row
// without it. If that fails the event is unfinished as before, and the next
// step reads the row: the commit may have got through all the same.
func (f *processFlight) parkItem(key instanceKey, it *flightItem) settle {
	if it.stray {
		return f.c.inTx // the row is past it
	}
	return func(ctx context.Context, record func(Tx) error) error {
		f.pos.mu.Lock()
		defer f.pos.mu.Unlock()
		q := f.queues[key]
		if q == nil || len(q.items) == 0 || q.items[0] != it {
			return errCheckpointMoved // the flight started over
		}
		items, upto := q.items, f.upto
		f.finish(key, q)
		to, ahead, err := f.row()
		if err == nil {
			err = f.c.inTx(ctx, func(tx Tx) error {
				moved, err := passCheckpointAhead(ctx, tx, f.c.reg.Service, f.pos.runner, f.pos.persisted, to, f.ahead, ahead)
				if err != nil {
					return err
				}
				if !moved {
					return errCheckpointMoved
				}
				return record(tx)
			})
		}
		if err != nil {
			q.items, f.queues[key], f.upto = items, q, upto
			f.pos.forget()
			return err
		}
		f.pos.wrote(to)
		f.ahead, f.unsaved = ahead, false
		return nil
	}
}

// deliver hands the event to the process, or fires its durable retry. The
// event is finished when it answers no wait and no error: it was reacted to
// or parked. A wait is for a durable retry that is not due.
func (f *processFlight) deliver(ctx context.Context, key instanceKey, it *flightItem) (wait time.Duration, err error) {
	ctx, end := f.c.tel.span(ctx, "loom.process.step",
		attribute.String("loom.runner", f.pos.runner), attribute.Int("loom.events", 1))
	start := nowUTC()
	finished := f.c.handling(ctx, f.pos.runner, it.seq)
	defer func() {
		finished(err == nil && wait == 0)
		end(err)
		f.c.tel.step(ctx, f.pos.runner, 1, start, err)
	}()
	park := f.parkItem(key, it)
	if !it.retrying {
		evt := it.evt
		if _, epoch := f.c.fan.readPosition(); epoch != it.epoch {
			// its content may have changed while it waited (logFanout.flush)
			events, err := f.c.readLog(ctx, f.c.db, it.seq-1, 1)
			if err != nil {
				return 0, err
			}
			if len(events) == 0 || events[0].GlobalSeq != it.seq {
				return 0, nil // no longer in the log
			}
			evt = events[0]
		}
		if err := f.c.deliverLocal(ctx, f.pos.runner, f.p, evt, park, f.c.inTx); err != nil {
			return 0, err
		}
	}
	till, err := f.c.fireOwnRetry(ctx, retryKey(f.p.Name, &Event{Service: f.c.reg.Service, GlobalSeq: it.seq}), park)
	if err != nil || till.IsZero() {
		return 0, err
	}
	it.retrying = true
	return min(max(time.Until(till), 100*time.Millisecond), flightWaitMax), nil
}

// report keeps an error for the next step to answer, which logs it.
func (f *processFlight) report(err error) {
	if f.err == nil {
		f.err = err
	}
}

func (f *processFlight) wake() {
	select {
	case f.pos.rw.ch <- struct{}{}:
	default:
	}
}

// passCheckpointAhead is passCheckpoint for a process with a flight: it
// writes what is finished past the position along with it, and only over what
// this flight left there.
func passCheckpointAhead(ctx context.Context, q executor, service, runner string, from, to int64, was, ahead string) (bool, error) {
	sql := `
		UPDATE loom_checkpoints SET global_seq = $3, ahead = $5, updated_at = now()
		WHERE service=$1 AND runner=$2 AND global_seq = $4 AND ahead = $6`
	if from == 0 {
		sql = `
		INSERT INTO loom_checkpoints AS c (service, runner, global_seq, ahead, updated_at)
		VALUES ($1,$2,$3,$5, now())
		ON CONFLICT (service, runner) DO UPDATE SET global_seq = $3, ahead = $5, updated_at = now()
		WHERE c.global_seq = $4 AND c.ahead = $6`
	}
	tag, err := q.Exec(ctx, sql, service, runner, to, from, ahead, was)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() > 0, nil
}
