package loom

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/google/uuid"
)

// Backfilling snapshots.
//
// A dispatch saves a snapshot when it crosses a multiple of @snapshot's n, and
// at no other time. BackfillSnapshots finds the streams for which that did not
// happen, or whose snapshot no load takes, and saves one of their last event.
//
// A stream is folded in a read-only transaction, from its first event and never
// from a snapshot: a snapshot saved after a shred no longer shows that there was
// one, and a rebuild must not start from what it is there to replace. The save
// is a short transaction of its own. Neither takes the service's log lock, so
// dispatches go on. What happened between the two is settled in the second:
//
//   - a snapshot of a later version stays (the upsert's condition);
//   - after a shred, whose epoch has changed, the stream is folded again, since
//     the state could hold what was erased;
//   - of a deleted stream nothing is saved, or a later stream of the same id
//     would load it.

const (
	snapshotBatch    = 100
	snapshotBatchMax = 1000
	snapshotAttempts = 5
	// snapshotFailures is how many failures the returned report keeps.
	snapshotFailures = 100
)

// SnapshotFinding is what BackfillSnapshots found of a stream's snapshot.
type SnapshotFinding string

const (
	SnapshotMissing    SnapshotFinding = "missing"     // n events or more, and no snapshot
	SnapshotStale      SnapshotFinding = "stale"       // a multiple of n was crossed after it
	SnapshotOtherShape SnapshotFinding = "other_shape" // not of this build's state, so never loaded
	SnapshotCurrent    SnapshotFinding = "current"     // the one a dispatch would have left
	SnapshotAhead      SnapshotFinding = "ahead"       // of a later version than the stream's last event
	snapshotShort      SnapshotFinding = "short"       // none, and fewer than n events
)

// SnapshotOutcome is what an applied backfill did about a stream.
type SnapshotOutcome string

const (
	SnapshotSaved     SnapshotOutcome = "saved"
	SnapshotUnchanged SnapshotOutcome = "unchanged" // a rebuild gave the state that was there
	SnapshotOvertaken SnapshotOutcome = "overtaken" // a dispatch saved a current one first
	SnapshotGone      SnapshotOutcome = "gone"      // the stream was deleted meanwhile
	SnapshotFailed    SnapshotOutcome = "failed"    // see Reason; its snapshot is as it was
)

// SnapshotReason says why a stream got no snapshot.
type SnapshotReason string

const (
	// SnapshotUnreadable: its events, an archive block or its key could not be
	// read. Detail has the error.
	SnapshotUnreadable SnapshotReason = "unreadable"
	// SnapshotIncomplete: its events do not start at version 1 or have a gap.
	SnapshotIncomplete SnapshotReason = "incomplete_history"
	// SnapshotUndecodable: this build cannot decode the event at EventVersion.
	SnapshotUndecodable SnapshotReason = "undecodable_event"
	// SnapshotFoldFailed: the fold of the event at EventVersion failed.
	SnapshotFoldFailed SnapshotReason = "fold_failed"
	// SnapshotPanicked: application code panicked at the event at EventVersion,
	// or on the finished state when that is 0.
	SnapshotPanicked SnapshotReason = "panicked"
	// SnapshotUnsealable: the stream is shredded, and a sealed field of its
	// state still gets a value, from an event field that is not sealed.
	SnapshotUnsealable SnapshotReason = "unsealable"
	// SnapshotNotSaved: the state could not be sealed or written. Detail has
	// the error.
	SnapshotNotSaved SnapshotReason = "not_saved"
	// SnapshotIsAhead: the snapshot there is ahead of the events. It is never
	// replaced by an older one.
	SnapshotIsAhead SnapshotReason = "ahead"
	// SnapshotBusy: dispatches or shreds overtook every attempt. Run it again.
	SnapshotBusy SnapshotReason = "busy"
)

// SnapshotCursor is the last stream a backfill has finished with. Its text,
// "aggregate/id/namespace", is what a report carries and a command line takes.
type SnapshotCursor struct {
	Namespace string
	Aggregate string
	ID        uuid.UUID
}

// MarshalText gives a zero cursor no text.
func (p SnapshotCursor) MarshalText() ([]byte, error) {
	if p == (SnapshotCursor{}) {
		return nil, nil
	}
	return []byte(p.Aggregate + "/" + p.ID.String() + "/" + p.Namespace), nil
}

func (p *SnapshotCursor) UnmarshalText(text []byte) error {
	*p = SnapshotCursor{}
	if len(text) == 0 {
		return nil
	}
	parts := strings.SplitN(string(text), "/", 3)
	if len(parts) != 3 || parts[0] == "" || parts[2] == "" {
		return errors.New("loom: a snapshot cursor is aggregate/id/namespace")
	}
	id, err := uuid.Parse(parts[1])
	if err != nil {
		return fmt.Errorf("loom: snapshot cursor: %w", err)
	}
	*p = SnapshotCursor{Namespace: parts[2], Aggregate: parts[0], ID: id}
	return nil
}

// SnapshotBackfillOptions selects and bounds BackfillSnapshots. The zero value
// plans for every aggregate with @snapshot in every namespace.
type SnapshotBackfillOptions struct {
	// Namespace and Aggregate narrow it to one of each. Empty is all.
	Namespace, Aggregate string
	// Apply saves the snapshots. Without it nothing is written.
	Apply bool
	// Rebuild takes in current snapshots too, for a fold that changed while the
	// state's shape stayed the same.
	Rebuild bool
	// Batch is how many streams are looked at between two calls of Progress
	// (100 if 0, at most 1000).
	Batch int
	// After goes on behind the Next of an earlier report, with the same options.
	After SnapshotCursor
	// Progress is called after each batch, on the calling goroutine. An error
	// from it ends the run.
	Progress func(SnapshotBackfill) error
}

// SnapshotStream is one stream that the plan contains. It has nothing of the
// stream's events or state.
type SnapshotStream struct {
	Aggregate string          `json:"aggregate"`
	Namespace string          `json:"namespace"`
	ID        uuid.UUID       `json:"id"`
	Version   int             `json:"version"`            // of its last event
	Snapshot  int             `json:"snapshot,omitempty"` // version of the snapshot found
	Found     SnapshotFinding `json:"found"`
	Outcome   SnapshotOutcome `json:"outcome,omitempty"` // empty in a plan
	Reason    SnapshotReason  `json:"reason,omitempty"`
	// EventVersion and EventType name the event that could not be folded.
	EventVersion int    `json:"event_version,omitempty"`
	EventType    string `json:"event_type,omitempty"`
	// Detail is an error of the database, the archive store or the keys. An error
	// of application code is left out, since it can quote an event.
	Detail string `json:"detail,omitempty"`
}

// SnapshotCounts are one aggregate's streams so far.
type SnapshotCounts struct {
	Aggregate  string `json:"aggregate"`
	Streams    int    `json:"streams"` // looked at
	Short      int    `json:"short"`   // no snapshot, and too short to have one
	Current    int    `json:"current"`
	Missing    int    `json:"missing"`
	Stale      int    `json:"stale"`
	OtherShape int    `json:"other_shape"`
	Ahead      int    `json:"ahead"`
	Planned    int    `json:"planned"` // to be saved: missing, stale, other_shape, and current in a rebuild

	Saved     int `json:"saved"`
	Unchanged int `json:"unchanged"`
	Overtaken int `json:"overtaken"`
	Gone      int `json:"gone"`
	Failed    int `json:"failed"`
}

// SnapshotBackfill is a report of BackfillSnapshots. The counts are of the
// whole run so far.
type SnapshotBackfill struct {
	Apply      bool             `json:"apply"`
	Rebuild    bool             `json:"rebuild"`
	Done       bool             `json:"done"`
	Aggregates []SnapshotCounts `json:"aggregates"`
	// Next is where to go on if the run is not done.
	Next SnapshotCursor `json:"next,omitzero"`
	// Batch is, in a call of Progress, what this batch found.
	Batch []SnapshotStream `json:"batch,omitempty"`
	// Failures are, in the returned report, the first 100 streams that got no
	// snapshot. Progress is given every one.
	Failures []SnapshotStream `json:"failures,omitempty"`
}

// BackfillSnapshots finds the streams whose snapshot is missing, too old or of
// another shape, and with Apply saves one of each stream's last event. Without
// Apply it only reports what it would do. A stream that cannot be folded is
// reported and passed over.
//
// It can run beside dispatches, which it does not hold up, and whose newer
// snapshots it keeps. When ctx ends it stops, also within a stream, and returns
// the report so far with the error. What it saved stays. Go on with After, or
// begin again: streams that are done are current then, and a repeat writes nothing.
// Close stops it likewise, but only between two streams, with ErrClosed.
//
// After a rebuild run it once more: a command that had loaded the old snapshot
// before the rebuild replaced it can still save a later one made from it.
func (c *Client) BackfillSnapshots(ctx context.Context, o SnapshotBackfillOptions) (SnapshotBackfill, error) {
	report := SnapshotBackfill{Apply: o.Apply, Rebuild: o.Rebuild, Next: o.After}
	// Each step that uses the store enters by itself, so that Close can come
	// between two. This is for a run that would have none.
	if err := c.refused(ctx); err != nil {
		return report, err
	}
	if o.Batch < 0 || o.Batch > snapshotBatchMax {
		return report, fmt.Errorf("loom: a snapshot backfill takes 1 to %d streams a batch", snapshotBatchMax)
	}
	if o.Batch == 0 {
		o.Batch = snapshotBatch
	}
	var aggs []*AggregateDef
	for _, a := range c.reg.Aggregates {
		if a.SnapshotEvery > 0 && a.NewState != nil && (o.Aggregate == "" || o.Aggregate == a.Name) {
			aggs = append(aggs, a)
		}
	}
	if err := c.reg.notForLedgers("snapshots", o.Aggregate, hasNoSnapshots); err != nil {
		return report, err
	}
	if o.Aggregate != "" && len(aggs) == 0 {
		return report, fmt.Errorf("loom: %s has no aggregate %q with @snapshot", c.reg.Service, o.Aggregate)
	}
	if o.After != (SnapshotCursor{}) && (o.Namespace != "" && o.After.Namespace != o.Namespace ||
		!slices.ContainsFunc(aggs, func(a *AggregateDef) bool { return a.Name == o.After.Aggregate })) {
		return report, errors.New("loom: the snapshot cursor is of a run with other options")
	}
	slices.SortFunc(aggs, func(a, b *AggregateDef) int { return cmp.Compare(a.Name, b.Name) })
	for _, a := range aggs {
		report.Aggregates = append(report.Aggregates, SnapshotCounts{Aggregate: a.Name})
	}
	if o.Apply && len(aggs) > 0 {
		if err := c.seedShredEpoch(ctx); err != nil {
			return report, err
		}
	}
	b := &snapshotBackfill{c: c, reader: c.historyReader(), o: o, report: &report}
	if err := b.run(ctx, aggs); err != nil {
		return report, err
	}
	report.Done, report.Next = true, SnapshotCursor{}
	return report, nil
}

// seedShredEpoch writes the row that a shred and the save of a snapshot meet on.
func (c *Client) seedShredEpoch(ctx context.Context) error {
	ctx, leave, err := c.enter(ctx, "snapshot backfill")
	if err != nil {
		return err
	}
	defer leave()
	_, err = c.db.Exec(ctx, `INSERT INTO loom_shred_epochs(service,epoch) VALUES ($1,0) ON CONFLICT DO NOTHING`, c.reg.Service)
	return err
}

type snapshotBackfill struct {
	c *Client
	// reader has keys and archive caches of its own. A serving client's keys can
	// predate a shred on another instance.
	reader *Client
	o      SnapshotBackfillOptions
	report *SnapshotBackfill
	looked int // streams since the last Progress
	batch  []SnapshotStream
}

func (b *snapshotBackfill) run(ctx context.Context, aggs []*AggregateDef) error {
	after := b.o.After
	ns, resumed := after.Namespace, after != (SnapshotCursor{})
	if !resumed && len(aggs) > 0 {
		var err error
		if ns, err = b.nextNamespace(ctx, ""); err != nil {
			return err
		}
	}
	for ns != "" && len(aggs) > 0 {
		for i, a := range aggs {
			if resumed && a.Name < after.Aggregate {
				continue
			}
			from, inclusive := uuid.Nil, true
			if resumed && a.Name == after.Aggregate {
				from, inclusive = after.ID, false
			}
			if err := b.streams(ctx, a, &b.report.Aggregates[i], ns, from, inclusive); err != nil {
				return err
			}
		}
		resumed = false
		var err error
		if ns, err = b.nextNamespace(ctx, ns); err != nil {
			return err
		}
	}
	return b.progress(true)
}

// nextNamespace is the first namespace with events after ns, or "".
func (b *snapshotBackfill) nextNamespace(ctx context.Context, ns string) (string, error) {
	if b.o.Namespace != "" {
		if ns == "" {
			return b.o.Namespace, nil
		}
		return "", nil
	}
	_, leave, err := b.c.enter(ctx, "snapshot backfill")
	if err != nil {
		return "", err
	}
	defer leave()
	var next string
	err = b.c.db.QueryRow(ctx, `SELECT namespace FROM loom_events WHERE service=$1 AND namespace>$2 ORDER BY namespace LIMIT 1`, b.c.reg.Service, ns).Scan(&next)
	if errors.Is(err, ErrNoRows) {
		return "", nil
	}
	return next, err
}

// streams goes through one aggregate's streams in one namespace.
func (b *snapshotBackfill) streams(ctx context.Context, a *AggregateDef, counts *SnapshotCounts, ns string, from uuid.UUID, inclusive bool) error {
	for {
		limit := b.o.Batch - b.looked
		page, err := b.page(ctx, a, ns, from, inclusive, limit)
		if err != nil {
			return err
		}
		for _, s := range page {
			if err := ctx.Err(); err != nil {
				return err
			}
			planned := s.Found == SnapshotMissing || s.Found == SnapshotStale || s.Found == SnapshotOtherShape ||
				b.o.Rebuild && s.Found == SnapshotCurrent
			if b.o.Apply && planned {
				if err := b.apply(ctx, a, &s); err != nil {
					return err
				}
			} else if b.o.Apply && s.Found == SnapshotAhead {
				s.Outcome, s.Reason = SnapshotFailed, SnapshotIsAhead
			}
			counts.add(s, planned)
			if planned || s.Found == SnapshotAhead {
				b.batch = append(b.batch, s)
			}
			if s.Outcome == SnapshotFailed && len(b.report.Failures) < snapshotFailures {
				b.report.Failures = append(b.report.Failures, s)
			}
			b.looked++
			b.report.Next = SnapshotCursor{Namespace: ns, Aggregate: a.Name, ID: s.ID}
			from, inclusive = s.ID, false
		}
		if err := b.progress(false); err != nil {
			return err
		}
		if len(page) < limit {
			return nil
		}
	}
}

func (n *SnapshotCounts) add(s SnapshotStream, planned bool) {
	n.Streams++
	switch s.Found {
	case snapshotShort:
		n.Short++
	case SnapshotCurrent:
		n.Current++
	case SnapshotMissing:
		n.Missing++
	case SnapshotStale:
		n.Stale++
	case SnapshotOtherShape:
		n.OtherShape++
	case SnapshotAhead:
		n.Ahead++
	}
	if planned {
		n.Planned++
	}
	switch s.Outcome {
	case SnapshotSaved:
		n.Saved++
	case SnapshotUnchanged:
		n.Unchanged++
	case SnapshotOvertaken:
		n.Overtaken++
	case SnapshotGone:
		n.Gone++
	case SnapshotFailed:
		n.Failed++
	}
}

// progress reports a full batch, or with last what is left of one.
func (b *snapshotBackfill) progress(last bool) error {
	if b.looked < b.o.Batch && !(last && b.looked > 0) {
		return nil
	}
	report := *b.report
	report.Aggregates = slices.Clone(report.Aggregates)
	report.Batch, report.Failures = b.batch, nil
	b.looked, b.batch = 0, nil
	if b.o.Progress == nil {
		return nil
	}
	return b.o.Progress(report)
}

const snapshotScope = `service=$1 AND namespace=$2 AND aggregate_type=$3`

// page reads the next streams and their snapshots. It steps from one id to the
// next in the index of loom_events_stream, and never reads a stream's events.
func (b *snapshotBackfill) page(ctx context.Context, a *AggregateDef, ns string, from uuid.UUID, inclusive bool, limit int) ([]SnapshotStream, error) {
	ctx, leave, err := b.c.enter(ctx, "snapshot backfill")
	if err != nil {
		return nil, err
	}
	defer leave()
	first := ">"
	if inclusive {
		first = ">="
	}
	rows, err := b.c.db.Query(ctx, `
		WITH RECURSIVE stream(id, n) AS (
			SELECT (SELECT aggregate_id FROM loom_events WHERE `+snapshotScope+` AND aggregate_id `+first+` $4
				ORDER BY aggregate_id LIMIT 1), 1
			UNION ALL
			SELECT (SELECT aggregate_id FROM loom_events WHERE `+snapshotScope+` AND aggregate_id > stream.id
				ORDER BY aggregate_id LIMIT 1), n+1 FROM stream WHERE stream.id IS NOT NULL AND n < $5
		)
		SELECT stream.id,
			(SELECT max(version) FROM loom_events WHERE `+snapshotScope+` AND aggregate_id = stream.id),
			COALESCE(s.version, 0), COALESCE(s.shape, ''), COALESCE(s.shape_version, 0)
		FROM stream LEFT JOIN loom_snapshots s
			ON s.service=$1 AND s.namespace=$2 AND s.aggregate_type=$3 AND s.aggregate_id = stream.id
		WHERE stream.id IS NOT NULL ORDER BY stream.id`,
		b.c.reg.Service, ns, a.Name, from, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	want := snapshotShape(a, a.NewState())
	var page []SnapshotStream
	for rows.Next() {
		s := SnapshotStream{Aggregate: a.Name, Namespace: ns}
		var shape string
		var shapeVersion int
		if err := rows.Scan(&s.ID, &s.Version, &s.Snapshot, &shape, &shapeVersion); err != nil {
			return nil, err
		}
		s.Found = findSnapshot(a.SnapshotEvery, s.Version, s.Snapshot, shape == want && shapeVersion == s.Snapshot)
		page = append(page, s)
	}
	return page, rows.Err()
}

// findSnapshot judges a snapshot as handleCommand would: one is due when the
// stream has crossed a multiple of every since the version it is of.
func findSnapshot(every, head, version int, loaded bool) SnapshotFinding {
	switch {
	case version > head:
		return SnapshotAhead
	case version == 0 && head < every:
		return snapshotShort
	case version == 0:
		return SnapshotMissing
	case !loaded:
		return SnapshotOtherShape
	case head/every > version/every:
		return SnapshotStale
	}
	return SnapshotCurrent
}

// snapshotFailure is a stream's own failure: the run goes on.
type snapshotFailure struct {
	reason  SnapshotReason
	version int
	typ     string
	err     error // shown, so never one of application code
}

func (f *snapshotFailure) Error() string { return "loom: snapshot: " + string(f.reason) }

// apply folds one stream and saves its snapshot. An error ends the run.
func (b *snapshotBackfill) apply(ctx context.Context, a *AggregateDef, s *SnapshotStream) error {
	ctx, leave, err := b.c.enter(ctx, "snapshot backfill")
	if err != nil {
		return err
	}
	defer leave()
	for range snapshotAttempts {
		s.Outcome, err = b.attempt(ctx, a, s)
		if err != nil || s.Outcome != "" {
			break
		}
	}
	if ctx.Err() != nil && s.Outcome == "" {
		return ctx.Err()
	}
	if err == nil {
		if s.Outcome == "" {
			s.Outcome, s.Reason = SnapshotFailed, SnapshotBusy
		}
		return nil
	}
	var failed *snapshotFailure
	if !errors.As(err, &failed) {
		return err
	}
	if failed.err != nil {
		// Of this stream only while the database still answers.
		var one int
		if b.c.db.QueryRow(ctx, "SELECT 1").Scan(&one) != nil {
			return failed.err
		}
		s.Detail = failed.err.Error()
	}
	s.Outcome, s.Reason, s.EventVersion, s.EventType = SnapshotFailed, failed.reason, failed.version, failed.typ
	return nil
}

// foldedStream is what a fold gives the save.
type foldedStream struct {
	version int
	seq     int64 // of the last event
	epoch   int64 // the service's shreds when it was read
	state   AggregateState
	doc     []byte // the state as replayDocument writes it
}

// attempt has no outcome when something overtook it and it is to be repeated.
func (b *snapshotBackfill) attempt(ctx context.Context, a *AggregateDef, s *SnapshotStream) (SnapshotOutcome, error) {
	// Which streams the fold found without a key. encryptFields then leaves
	// their fields out, unless one was made since, and mints none.
	ctx = context.WithValue(ctx, rebuildRedactions{}, make(map[string]bool))
	clear(b.reader.deks)
	clear(b.reader.keyHomes)
	folded, outcome, err := b.fold(ctx, a, s)
	if err != nil || outcome != "" {
		return outcome, err
	}
	return b.save(ctx, a, s, folded)
}

func (b *snapshotBackfill) fold(ctx context.Context, a *AggregateDef, s *SnapshotStream) (f foldedStream, outcome SnapshotOutcome, err error) {
	var at Event // the event that application code is given
	defer func() {
		if recover() != nil {
			// The panic can quote the event, so only its place is told.
			err = &snapshotFailure{reason: SnapshotPanicked, version: at.Version, typ: at.Type}
		}
	}()
	unreadable := func(err error) error { return &snapshotFailure{reason: SnapshotUnreadable, err: err} }
	tx, err := b.c.beginHistory(ctx)
	if err != nil {
		return f, "", err
	}
	defer tx.Rollback(ctx)
	if err := tx.QueryRow(ctx, `SELECT epoch FROM loom_shred_epochs WHERE service=$1`, b.c.reg.Service).Scan(&f.epoch); err != nil {
		return f, "", err
	}
	args := []any{b.c.reg.Service, s.Namespace, a.Name, s.ID}
	var head, version, shapeVersion int
	var shape string
	var stored []byte
	if err := tx.QueryRow(ctx, `SELECT COALESCE(max(version), 0) FROM loom_events WHERE `+replayStream, args...).Scan(&head); err != nil {
		return f, "", err
	}
	if head == 0 {
		return f, SnapshotGone, nil
	}
	err = tx.QueryRow(ctx, `SELECT version, COALESCE(shape, ''), COALESCE(shape_version, 0), state FROM loom_snapshots WHERE `+replayStream, args...).
		Scan(&version, &shape, &shapeVersion, &stored)
	if err != nil && !errors.Is(err, ErrNoRows) {
		return f, "", err
	}
	f.state = a.NewState()
	loaded := shape == snapshotShape(a, f.state) && shapeVersion == version
	switch findSnapshot(a.SnapshotEvery, head, version, loaded) {
	case SnapshotAhead:
		return f, "", &snapshotFailure{reason: SnapshotIsAhead}
	case SnapshotCurrent:
		if !b.o.Rebuild {
			return f, SnapshotOvertaken, nil
		}
	case snapshotShort: // deleted, and begun again under the same id
		return f, SnapshotGone, nil
	}

	for f.version < head {
		events, err := b.reader.queryEvents(ctx, tx, `SELECT global_seq, namespace, aggregate_type, aggregate_id, version, type, schema_version, at,
			correlation_id, causation_id, actor, `+eventPayloadSQL+` FROM loom_events WHERE `+replayStream+`
			AND version>$5 ORDER BY version LIMIT $6`, append(args[:4:4], f.version, replayBatch)...)
		if err != nil {
			return f, "", unreadable(err)
		}
		if len(events) == 0 {
			return f, "", &snapshotFailure{reason: SnapshotIncomplete, version: f.version + 1}
		}
		for _, e := range events {
			if err := ctx.Err(); err != nil {
				return f, "", err
			}
			if e.Version != f.version+1 {
				return f, "", &snapshotFailure{reason: SnapshotIncomplete, version: f.version + 1}
			}
			at = Event{Version: e.Version, Type: e.Type}
			decoded, err := b.reader.decodeEvent(ctx, e)
			if err != nil {
				return f, "", &snapshotFailure{reason: SnapshotUndecodable, version: at.Version, typ: at.Type}
			}
			if err := f.state.Fold(decoded.Type, decoded.Data); err != nil {
				return f, "", &snapshotFailure{reason: SnapshotFoldFailed, version: at.Version, typ: at.Type}
			}
			f.version, f.seq = e.Version, e.GlobalSeq
		}
	}
	at = Event{}
	if f.doc, err = replayDocument(f.state); err != nil {
		return f, "", &snapshotFailure{reason: SnapshotFoldFailed}
	}
	if loaded && version == head {
		// One that cannot be opened is replaced like one that differs.
		if stored, err := b.reader.decryptFields(ctx, tx, s.Namespace, s.ID, stored, a.StatePII, b.reader.snapshotSealed(a.Name, s.Namespace, s.ID, version)); err == nil && loadsAs(a, stored, f.doc) {
			return f, SnapshotUnchanged, nil
		}
	}
	return f, "", ctx.Err()
}

// loadsAs reports whether a load of the snapshot data gives the state doc.
func loadsAs(a *AggregateDef, data, doc []byte) (same bool) {
	defer func() {
		if recover() != nil {
			same = false
		}
	}()
	state := a.NewState()
	if json.Unmarshal(data, state) != nil {
		return false
	}
	got, err := replayDocument(state)
	return err == nil && bytes.Equal(got, doc)
}

func (b *snapshotBackfill) save(ctx context.Context, a *AggregateDef, s *SnapshotStream, f foldedStream) (SnapshotOutcome, error) {
	notSaved := func(err error) error { return &snapshotFailure{reason: SnapshotNotSaved, err: err} }
	tx, err := b.c.db.Begin(ctx)
	if err != nil {
		return "", notSaved(err)
	}
	defer tx.Rollback(ctx)
	// DeleteStream deletes the events first and the snapshot after them. With the
	// event locked it either waits, and then finds this snapshot, or has already
	// deleted it. Archiving the event is not held up. SQLite has one writer.
	event, epoch := `SELECT global_seq FROM loom_events WHERE global_seq=$1`, `SELECT epoch FROM loom_shred_epochs WHERE service=$1`
	if b.c.pool != nil {
		event += " FOR KEY SHARE"
		epoch += " FOR SHARE"
	}
	var seq, now int64
	switch err := tx.QueryRow(ctx, event, f.seq).Scan(&seq); {
	case errors.Is(err, ErrNoRows):
		return "", nil
	case err != nil:
		return "", notSaved(err)
	}
	if err := tx.QueryRow(ctx, epoch, b.c.reg.Service).Scan(&now); err != nil {
		return "", notSaved(err)
	}
	if now != f.epoch {
		return "", nil
	}
	// sealed with the key the fold read, if it needed one
	data, err := b.reader.sealSnapshot(ctx, tx, a, s.Namespace, s.ID, f.state)
	if err != nil {
		return "", notSaved(err)
	}
	if rebuildRedacted(ctx, s.Namespace, s.ID) {
		// With a key that was made since the fold the fields are sealed all the same.
		opened, err := b.reader.decryptFields(ctx, tx, s.Namespace, s.ID, data, a.StatePII, sealedWhen{})
		if err != nil {
			return "", notSaved(err)
		}
		if !loadsAs(a, opened, f.doc) {
			return "", &snapshotFailure{reason: SnapshotUnsealable}
		}
	}
	tag, err := tx.Exec(ctx, upsertSnapshotSQL+` WHERE loom_snapshots.version <= EXCLUDED.version`,
		b.c.reg.Service, s.Namespace, a.Name, s.ID, f.version, data, snapshotShape(a, f.state))
	if err != nil {
		return "", notSaved(err)
	}
	if tag.RowsAffected() == 0 {
		return "", nil
	}
	if err := tx.Commit(ctx); err != nil {
		return "", notSaved(err)
	}
	return SnapshotSaved, nil
}
