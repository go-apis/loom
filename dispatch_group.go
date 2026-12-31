package loom

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"

	"go.opentelemetry.io/otel/attribute"
)

// A caller's transaction (transaction.go) handles commands together. A
// unit's queue is cut into runs of aggregate and record commands. The
// streams of a run are loaded at once, its commands are handled in order,
// and what they wrote goes out at once, in the same order. A command to a
// stream that an earlier one of the run wrote is handled on the state that
// one left. Any other kind of command ends a run.
//
// Each handler is given a state of its own, as Dispatch loads one for each:
// what it does to it is no part of what the commands before it have left to
// write, nor of what the next is handled on, unless it was stored.
//
// A handler sees the unit as Dispatch would show it: a read through the
// context first writes what the commands before it left to write. A policy
// reacts when its run is written, so its reads also see the later commands
// of that run.

// group is one such run.
type group struct {
	u       *unit
	items   []*groupItem
	streams []*groupStream
	// items before handled have run, and those before written are written
	handled, written int
	// err is a failed write: the unit cannot go on, whatever a handler
	// makes of the error its read gave it
	err error
}

// groupItem is a command to an aggregate (def) or a record (rdef).
type groupItem struct {
	q      queuedCommand
	stream *groupStream
	def    *CommandDef
	rdef   *RecordCommandDef

	// what the command leaves to write
	events  []*Event
	data    [][]byte // of the events
	state   any      // as its handler and events left it
	doc     []byte   // state, for a record or a snapshot that is due
	version int
}

// groupStream is a stream of the run, an aggregate's or a record's, as the
// commands handled so far leave it.
type groupStream struct {
	streamKey
	agg     *AggregateDef
	rec     *RecordDef
	state   any // what the next command is handled on
	version int
	existed bool // the record has a row
	left    int  // commands not yet handled
}

type streamKey struct {
	name string
	ref  streamRef
}

// group is the run that the first commands of batch make.
func (u *unit) group(batch []queuedCommand) *group {
	g, streams := &group{u: u}, map[streamKey]*groupStream{}
	for _, q := range batch[:min(len(batch), streamBatch)] {
		item := u.c.groupItem(q)
		if item == nil {
			break
		}
		if known := streams[item.stream.streamKey]; known != nil {
			item.stream = known
		} else {
			streams[item.stream.streamKey] = item.stream
			g.streams = append(g.streams, item.stream)
		}
		item.stream.left++
		g.items = append(g.items, item)
	}
	return g
}

// groupItem is nil for a command that handleCommand must see: one of its
// special kinds, or one it refuses.
func (c *Client) groupItem(q queuedCommand) *groupItem {
	switch q.cmd.(type) {
	case *scheduledCommand, *cancelTimer, *asBatch, *settingSeed, *SeriesAppend:
		return nil
	}
	name := q.cmd.LoomCommand()
	if newSettingCommand(name) != nil {
		return nil
	}
	item, stream := &groupItem{q: q}, &groupStream{}
	if stream.agg, item.def = c.reg.aggregateForCommand(name); item.def != nil {
		stream.name = stream.agg.Name
	} else if stream.rec, item.rdef = c.reg.recordForCommand(name); item.rdef != nil {
		stream.name = stream.rec.Name
	} else {
		return nil
	}
	stream.ref.namespace, stream.ref.id = q.cmd.CommandTarget()
	if stream.ref.namespace == "" {
		return nil
	}
	item.stream = stream
	return item
}

func (g *group) run(ctx context.Context) error {
	c, u := g.u.c, g.u
	if err := g.load(ctx); err != nil {
		return err
	}
	hctx := context.WithValue(ctx, readerKey{}, StateReader(txReader{c: c, q: u.tx, pending: g.write}))
	for _, i := range g.items {
		if err := g.handle(ctx, hctx, i); err != nil {
			return err
		}
		g.handled++
	}
	if err := g.write(ctx); err != nil {
		return err
	}
	for _, i := range g.items {
		for _, evt := range i.events {
			if err := u.react(ctx, i.q, evt); err != nil {
				return err
			}
		}
	}
	return nil
}

// handle runs i's command, whose handler reads through hctx, and keeps what
// it leaves to write.
func (g *group) handle(ctx, hctx context.Context, i *groupItem) error {
	c, s, meta := g.u.c, i.stream, g.u.metaOf(i.q)
	s.left--
	var err error
	if s.state == nil { // the command before had the only copy
		if err = g.write(ctx); err != nil {
			return err
		}
		if s.state, s.version, err = c.loadState(ctx, g.u.tx, s.agg, s.ref.namespace, s.ref.id); err != nil {
			return err
		}
	}
	// the handler may change i.state; next, if any, stays as it is
	var next AggregateState
	i.state = s.state
	if s.agg != nil {
		if s.left > 0 {
			if own := copyState(s.agg, s.state.(AggregateState)); own != nil {
				next, i.state = s.state.(AggregateState), own
			}
		}
		i.events, err = c.runAggregate(hctx, s.agg, i.def, i.q.cmd, meta, i.state.(AggregateState), s.version)
	} else {
		i.events, err = c.runRecord(hctx, s.rec, i.rdef, i.q.cmd, meta, i.state, s.version)
	}
	if g.err != nil {
		return g.err
	}
	if err != nil {
		return err
	}
	for _, e := range i.events {
		data, err := json.Marshal(e.Data)
		if err != nil {
			return fmt.Errorf("marshal %s: %w", e.Type, err)
		}
		i.data = append(i.data, data)
	}
	i.version = s.version + len(i.events)
	if s.rec != nil && len(i.events) == 0 {
		i.version++ // state-only write still advances the row version
	}
	if s.rec != nil || snapshotDue(s.agg, i.events) {
		if i.doc, err = json.Marshal(i.state); err != nil {
			return err
		}
	}
	s.version = i.version
	if s.left == 0 {
		return nil
	}

	// the state a load would find once i is written
	switch {
	case s.rec != nil:
		s.state = s.rec.NewState()
		if err := json.Unmarshal(i.doc, s.state); err != nil {
			return fmt.Errorf("record %s/%s: %w", s.name, s.ref.id, err)
		}
	case i.doc != nil:
		s.state = s.agg.NewState()
		if err := json.Unmarshal(i.doc, s.state); err != nil {
			return fmt.Errorf("snapshot %s/%s: %w", s.name, s.ref.id, err)
		}
	case next == nil:
		s.state = nil
	default:
		for n, e := range i.events {
			payload, err := c.decode(ctx, e.Type, e.SchemaVersion, i.data[n])
			if err != nil {
				return err
			}
			if err := next.Fold(e.Type, payload); err != nil {
				return fmt.Errorf("fold %s at version %d: %w", e.Type, e.Version, err)
			}
		}
	}
	return nil
}

// copyState is a copy of state that shares nothing with it, or nil if JSON
// does not carry all of it.
func copyState(agg *AggregateDef, state AggregateState) AggregateState {
	raw, err := json.Marshal(state)
	if err != nil {
		return nil
	}
	out := agg.NewState()
	if json.Unmarshal(raw, out) != nil || !reflect.DeepEqual(state, out) {
		return nil
	}
	return out
}

// load reads the state of every stream, and locks the records' rows as
// handleRecordCommand does.
func (g *group) load(ctx context.Context) error {
	c, tx := g.u.c, g.u.tx
	aggs, recs := map[*AggregateDef][]streamRef{}, map[*RecordDef][]streamRef{}
	for _, s := range g.streams {
		if s.agg != nil {
			aggs[s.agg] = append(aggs[s.agg], s.ref)
		} else {
			recs[s.rec] = append(recs[s.rec], s.ref)
		}
	}
	// in the registry's order, so that two groups lock alike
	loaded, found := map[*AggregateDef]map[streamRef]LoadedState{}, map[*RecordDef]map[streamRef]recordRow{}
	for _, agg := range c.reg.Aggregates {
		if refs := aggs[agg]; refs != nil {
			var err error
			if loaded[agg], err = c.loadStates(ctx, tx, agg, refs); err != nil {
				return err
			}
		}
	}
	for _, rec := range c.reg.Records {
		if refs := recs[rec]; refs != nil {
			var err error
			if found[rec], err = c.recordRows(ctx, tx, rec, refs, "FOR UPDATE OF loom_records"); err != nil {
				return err
			}
		}
	}
	for _, s := range g.streams {
		if s.agg != nil {
			l := loaded[s.agg][s.ref]
			s.state, s.version = l.State, l.Version
		} else if r, ok := found[s.rec][s.ref]; ok {
			s.state, s.version, s.existed = r.state, r.version, true
		} else {
			s.state = s.rec.NewState()
		}
	}
	return nil
}

// write writes what the handled commands have left to write.
func (g *group) write(ctx context.Context) error {
	if g.err != nil {
		return g.err
	}
	items := g.items[g.written:g.handled]
	if len(items) == 0 {
		return nil
	}
	g.written = g.handled
	g.err = g.writeItems(ctx, items)
	return g.err
}

func (g *group) writeItems(ctx context.Context, items []*groupItem) error {
	c, tx := g.u.c, g.u.tx

	// everything is sealed before the log lock is taken (see appendEvents)
	var events []*Event
	var docs, states []piiDoc
	var streams []*groupStream // that items changed
	last, snapshots := map[*groupStream]*groupItem{}, map[*groupStream]*groupItem{}
	for _, i := range items {
		s := i.stream
		if s.agg != nil && len(i.events) == 0 {
			continue
		}
		if last[s] == nil {
			streams = append(streams, s)
		}
		last[s] = i
		if s.agg != nil && i.doc != nil {
			snapshots[s] = i
		}
		for n, e := range i.events {
			var fields []string
			if def := c.reg.eventDef(e.Type); def != nil {
				fields = def.PII
			}
			events = append(events, e)
			docs = append(docs, piiDoc{s.ref, i.data[n], fields})
		}
	}
	// a stream's record or table row is as its last command left it, its
	// snapshot as the last that made one due did
	var rows, snaps []*groupItem
	for _, s := range streams {
		rows = append(rows, last[s])
		if s.rec != nil {
			states = append(states, piiDoc{s.ref, last[s].doc, s.rec.StatePII})
		} else {
			states = append(states, piiDoc{ref: s.ref})
		}
	}
	for _, s := range streams {
		if i := snapshots[s]; i != nil {
			snaps = append(snaps, i)
			states = append(states, piiDoc{s.ref, i.doc, s.agg.StatePII})
		}
	}
	docs = append(docs, states...)
	kctx, err := c.keysFor(ctx, tx, docs, true)
	if err != nil {
		return err
	}
	sealed := make([][]byte, len(docs))
	for n, d := range docs {
		if sealed[n], err = c.encryptFields(kctx, tx, d.ref.namespace, d.ref.id, d.data, d.fields); err != nil {
			return err
		}
	}

	if len(events) > 0 {
		if err := c.lockLog(ctx, tx); err != nil {
			return err
		}
		if err := c.recordFloors(ctx, tx, events); err != nil {
			return err
		}
		if err := c.insertEventRows(ctx, tx, events, sealed); err != nil {
			return err
		}
		if err := c.noteLoopRows(ctx, tx, events); err != nil {
			return err
		}
	}
	if err := g.writeStates(ctx, rows, snaps, sealed[len(events):]); err != nil {
		return err
	}
	var outbox [][]any
	for _, e := range events {
		if c.publishes(e) {
			row, err := outboxRow(ctx, e)
			if err != nil {
				return err
			}
			outbox = append(outbox, row)
		}
	}
	g.u.published = g.u.published || len(outbox) > 0
	return insertOutbox.exec(ctx, tx, outbox)
}

// writeStates writes the records and table rows that rows leave, and the
// snapshots of snaps. sealed holds the state of each, rows before snaps, nil
// for an aggregate's in rows.
func (g *group) writeStates(ctx context.Context, rows, snaps []*groupItem, sealed [][]byte) error {
	c, tx := g.u.c, g.u.tx
	stateRow := func(i *groupItem, state []byte) []any {
		s := i.stream
		return []any{c.reg.Service, s.ref.namespace, s.name, s.ref.id, i.version, state}
	}
	var changed, created, snapshots [][]any
	var expect []*groupItem // of created
	mirrors := map[*tableSQL][][]any{}
	for n, i := range rows {
		s := i.stream
		if s.rec != nil {
			if s.existed {
				changed = append(changed, stateRow(i, sealed[n]))
			} else {
				created = append(created, stateRow(i, sealed[n]))
				expect = append(expect, i)
			}
		} else if ts := c.tables[s.name]; ts != nil {
			args, err := ts.mirrorArgs(c.reg.Service, s.ref.namespace, s.ref.id, i.state.(AggregateState), i.version)
			if err != nil {
				return fmt.Errorf("loom: %s table mirror: %w", s.name, err)
			}
			mirrors[ts] = append(mirrors[ts], args)
		}
	}
	for n, i := range snaps {
		snapshots = append(snapshots, stateRow(i, sealed[len(rows)+n]))
	}

	// the changed rows are locked since load, so each of them is an update
	if err := updateRecords.exec(ctx, tx, changed); err != nil {
		return err
	}
	inserted := map[streamKey]bool{}
	if err := insertRecords.query(ctx, tx, created, func(row ScanRow) error {
		var k streamKey
		if err := row.Scan(&k.ref.namespace, &k.name, &k.ref.id); err != nil {
			return err
		}
		inserted[k] = true
		return nil
	}); err != nil {
		return err
	}
	for _, i := range expect {
		s := i.stream
		if !inserted[s.streamKey] {
			return &ConflictError{AggregateType: s.name, AggregateID: s.ref.id, Version: i.version}
		}
		s.existed = true
	}
	for _, agg := range c.reg.Aggregates {
		if ts := c.tables[agg.Name]; ts != nil {
			if err := ts.mirrorRows.exec(ctx, tx, mirrors[ts]); err != nil {
				return fmt.Errorf("loom: %s table mirror: %w", agg.Name, err)
			}
		}
	}
	return insertSnapshots.exec(ctx, tx, snapshots)
}

var (
	insertEvents = rowInsert{
		into: insertEventInto,
		row:  `(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		tail: `ON CONFLICT (service, namespace, aggregate_type, aggregate_id, version) DO NOTHING
			RETURNING global_seq, namespace, aggregate_type, aggregate_id, version`,
	}
	updateRecords = rowInsert{
		into: `INSERT INTO loom_records (service, namespace, record_type, id, version, data)`,
		row:  `(?, ?, ?, ?, ?, ?)`,
		tail: `ON CONFLICT (service, namespace, record_type, id)
			DO UPDATE SET version = EXCLUDED.version, data = EXCLUDED.data, updated_at = now()`,
	}
	insertRecords = rowInsert{
		into: updateRecords.into,
		row:  updateRecords.row,
		tail: `ON CONFLICT (service, namespace, record_type, id) DO NOTHING RETURNING namespace, record_type, id`,
	}
	insertSnapshots = rowInsert{
		into: `INSERT INTO loom_snapshots (service, namespace, aggregate_type, aggregate_id, version, state)`,
		row:  `(?, ?, ?, ?, ?, ?)`,
		tail: `ON CONFLICT (service, namespace, aggregate_type, aggregate_id)
			DO UPDATE SET version = EXCLUDED.version, state = EXCLUDED.state`,
	}
	insertOutbox = rowInsert{
		into: `INSERT INTO loom_outbox (service, ordering_key, envelope)`,
		row:  `(?, ?, ?)`,
	}
	upsertLoopDue = rowInsert{
		into: `INSERT INTO loom_loop_due (service, aggregate_type, namespace, aggregate_id, next_look, event_at, outside_at, event_version, outside_version)`,
		row:  `(?, ?, ?, ?, clock_timestamp(), clock_timestamp(), CASE WHEN ? THEN clock_timestamp() END, 1, CASE WHEN ? THEN 1 ELSE 0 END)`,
		tail: fmt.Sprintf(`ON CONFLICT (service, aggregate_type, namespace, aggregate_id) DO UPDATE
			SET event_at = clock_timestamp(),
			    event_version = COALESCE(loom_loop_due.event_version, 1) + 1,
			    outside_at = CASE WHEN EXCLUDED.outside_version > 0 THEN clock_timestamp() ELSE loom_loop_due.outside_at END,
			    outside_version = CASE WHEN EXCLUDED.outside_version > 0 THEN COALESCE(loom_loop_due.outside_version, 1) + 1 ELSE loom_loop_due.outside_version END,
			    next_look = LEAST(loom_loop_due.next_look, clock_timestamp() + %d * interval '1 microsecond')`, LoopSoon.Microseconds()),
	}
)

// insertEventRows is insertEvents for events of many streams. A version that
// is taken has no row in the result, which names the first such event, where
// a unique violation would name none.
func (c *Client) insertEventRows(ctx context.Context, tx Tx, events []*Event, sealed [][]byte) error {
	type key struct {
		streamKey
		version int
	}
	rows := make([][]any, len(events))
	for i, e := range events {
		rows[i] = insertEventArgs(e, sealed[i])
	}
	seqs := make(map[key]int64, len(events))
	if err := insertEvents.query(ctx, tx, rows, func(row ScanRow) error {
		var k key
		var seq int64
		if err := row.Scan(&seq, &k.ref.namespace, &k.name, &k.ref.id, &k.version); err != nil {
			return err
		}
		seqs[k] = seq
		return nil
	}); err != nil {
		return err
	}
	for _, e := range events {
		seq, ok := seqs[key{streamKey{e.AggregateType, streamRef{e.Namespace, e.AggregateID}}, e.Version}]
		if !ok {
			return &ConflictError{AggregateType: e.AggregateType, AggregateID: e.AggregateID, Version: e.Version}
		}
		e.GlobalSeq = seq
		c.tel.count(ctx, c.tel.appended, 1, attribute.String("loom.event", e.Type))
	}
	return nil
}

// noteLoopRows is noteLoopEvents for events of many streams.
func (c *Client) noteLoopRows(ctx context.Context, tx Tx, evts []*Event) error {
	if targets, _ := ctx.Value(loopHandoffTargetsKey{}).([]ChildRef); len(targets) > 0 {
		return c.noteLoopEvents(ctx, tx, evts) // which bounds its wait for each
	}
	own, _ := ctx.Value(ownLookKey{}).(loopInstance)
	seen := map[loopInstance]bool{}
	var rows [][]any
	for _, e := range evts {
		in := loopInstance{e.AggregateType, e.Namespace, e.AggregateID}
		if seen[in] || c.looping(e.AggregateType) == nil {
			continue
		}
		seen[in] = true
		outside := in != own
		rows = append(rows, []any{c.reg.Service, e.AggregateType, e.Namespace, e.AggregateID, outside, outside})
	}
	return upsertLoopDue.exec(ctx, tx, rows)
}
