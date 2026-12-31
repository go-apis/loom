package loom

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
)

// LoadedState is an aggregate's folded state and the version it is at.
type LoadedState struct {
	State   AggregateState
	Version int
}

// LoadMany is the batched Load: the streams of up to 256 ids are read by
// the same few statements as one. Every id is in the result. One without
// events has the initial state at version 0, as Load answers it.
func (c *Client) LoadMany(ctx context.Context, aggregate, namespace string, ids []uuid.UUID) (map[uuid.UUID]LoadedState, error) {
	return c.loadMany(ctx, c.db, aggregate, namespace, ids)
}

// loadMany is LoadMany on q: the pool, or a caller's transaction.
func (c *Client) loadMany(ctx context.Context, q querier, aggregate, namespace string, ids []uuid.UUID) (map[uuid.UUID]LoadedState, error) {
	agg := c.reg.aggregateDef(aggregate)
	if agg == nil {
		return nil, fmt.Errorf("loom: unknown aggregate %s", aggregate)
	}
	refs := refsOf(namespace, ids)
	start := time.Now()
	loaded, err := c.loadStates(ctx, q, agg, refs)
	if err != nil {
		return nil, err
	}
	if p := c.perf(); p != nil && len(refs) > 0 {
		p.workload(agg.Name, PerfWorkload{Loads: int64(len(refs)), LoadMS: float64(time.Since(start)) / float64(time.Millisecond)})
	}
	out := make(map[uuid.UUID]LoadedState, len(loaded))
	for ref, l := range loaded {
		out[ref.id] = l
	}
	return out, nil
}

// Records is the batched Record: one query for up to 256 ids. An id with no
// record in the namespace is absent from the result.
func (c *Client) Records(ctx context.Context, record, namespace string, ids []uuid.UUID) (map[uuid.UUID]any, error) {
	return c.recordsByID(ctx, c.db, record, namespace, ids)
}

// recordsByID is Records on q: the pool, or a caller's transaction.
func (c *Client) recordsByID(ctx context.Context, q querier, record, namespace string, ids []uuid.UUID) (map[uuid.UUID]any, error) {
	rec := c.reg.recordDef(record)
	if rec == nil {
		return nil, fmt.Errorf("loom: unknown record %s", record)
	}
	rows, err := c.recordRows(ctx, q, rec, refsOf(namespace, ids), "")
	if err != nil {
		return nil, err
	}
	out := make(map[uuid.UUID]any, len(rows))
	for ref, r := range rows {
		out[ref.id] = r.state
	}
	return out, nil
}

type recordRow struct {
	version int
	state   any
}

// recordRows reads the records of distinct refs that exist. lock is a
// locking clause on loom_records.
func (c *Client) recordRows(ctx context.Context, q querier, rec *RecordDef, refs []streamRef, lock string) (map[streamRef]recordRow, error) {
	out := make(map[streamRef]recordRow, len(refs))
	for batch := range slices.Chunk(refs, streamBatch) {
		want, args, err := c.wantSQL([]any{c.reg.Service, rec.Name}, batch, nil)
		if err != nil {
			return nil, err
		}
		var docs []piiDoc
		var versions []int
		rows, err := q.Query(ctx, `
			SELECT namespace, id, version, data FROM `+want+` CROSS JOIN loom_records
			WHERE service=$1 AND record_type=$2 AND namespace=w_ns AND id=w_id
			ORDER BY namespace, id `+lock, args...)
		if err := eachRow(rows, err, func(row ScanRow) error {
			d, v := piiDoc{fields: rec.StatePII}, 0
			if err := row.Scan(&d.ref.namespace, &d.ref.id, &v, &d.data); err != nil {
				return err
			}
			docs, versions = append(docs, d), append(versions, v)
			return nil
		}); err != nil {
			return nil, err
		}
		kctx, err := c.keysFor(ctx, q, docs, false)
		if err != nil {
			return nil, err
		}
		for i, d := range docs {
			data, err := c.decryptFields(kctx, q, d.ref.namespace, d.ref.id, d.data, d.fields, sealedWhen{})
			if err != nil {
				return nil, fmt.Errorf("record %s/%s: %w", rec.Name, d.ref.id, err)
			}
			state := rec.NewState()
			if err := json.Unmarshal(data, state); err != nil {
				return nil, fmt.Errorf("record %s/%s: %w", rec.Name, d.ref.id, err)
			}
			out[d.ref] = recordRow{version: versions[i], state: state}
		}
	}
	return out, nil
}

// loadStates is loadState for each of distinct refs.
func (c *Client) loadStates(ctx context.Context, q querier, agg *AggregateDef, refs []streamRef) (map[streamRef]LoadedState, error) {
	out := make(map[streamRef]LoadedState, len(refs))
	for batch := range slices.Chunk(refs, streamBatch) {
		if err := c.foldStates(ctx, q, agg, batch, out); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// foldStates is foldState for one batch of refs, read by the same steps:
// where each fold starts, its baseline or snapshot, then the events after it.
func (c *Client) foldStates(ctx context.Context, q querier, agg *AggregateDef, refs []streamRef, out map[streamRef]LoadedState) error {
	bases, err := c.baselines(ctx, q, agg, refs)
	if err != nil {
		return err
	}
	type origin struct {
		kind string
		data []byte
	}
	origins, after := map[streamRef]origin{}, map[streamRef]int{}
	for ref, b := range bases {
		origins[ref], after[ref] = origin{"baseline", b.state}, b.version
	}
	if agg.SnapshotEvery > 0 {
		want, args, err := c.wantSQL([]any{c.reg.Service, agg.Name}, refs, nil)
		if err != nil {
			return err
		}
		// only a snapshot of the state's shape counts (snapshotShape)
		args = append(args, snapshotShape(agg, agg.NewState()))
		rows, err := q.Query(ctx, `
			SELECT namespace, aggregate_id, version, state FROM `+want+` CROSS JOIN loom_snapshots
			WHERE service=$1 AND aggregate_type=$2 AND namespace=w_ns AND aggregate_id=w_id
			  AND shape=$`+fmt.Sprint(len(args))+` AND shape_version=version`, args...)
		if err := eachRow(rows, err, func(row ScanRow) error {
			var ref streamRef
			var version int
			var state []byte
			if err := row.Scan(&ref.namespace, &ref.id, &version, &state); err != nil {
				return err
			}
			if base := bases[ref]; base != nil && version <= base.version {
				return nil // folded without the baseline
			}
			origins[ref], after[ref] = origin{"snapshot", state}, version
			return nil
		}); err != nil {
			return err
		}
	}

	want, args, err := c.wantSQL([]any{c.reg.Service, agg.Name}, refs, after)
	if err != nil {
		return err
	}
	type archive struct {
		ref    streamRef
		index  int
		seq    int64
		packed []byte
	}
	evts := map[streamRef][]streamEvent{}
	var archives []archive
	rows, err := q.Query(ctx, `
		SELECT namespace, aggregate_id, global_seq, version, type, schema_version, at, `+eventPayloadSQL+`
		FROM `+want+` CROSS JOIN loom_events
		WHERE service=$1 AND aggregate_type=$2 AND namespace=w_ns AND aggregate_id=w_id AND version > w_after
		ORDER BY namespace, aggregate_id, version`, args...)
	if err := eachRow(rows, err, func(row ScanRow) error {
		var a archive
		var e streamEvent
		if err := row.Scan(&a.ref.namespace, &a.ref.id, &a.seq, &e.v, &e.typ, &e.sv, &e.at, &e.data, &a.packed); err != nil {
			return err
		}
		e.seq = a.seq
		if e.data == nil {
			a.index = len(evts[a.ref])
			archives = append(archives, a)
		}
		evts[a.ref] = append(evts[a.ref], e)
		return nil
	}); err != nil {
		return err
	}
	for _, a := range archives {
		if evts[a.ref][a.index].data, err = c.payload(ctx, a.seq, nil, a.packed); err != nil {
			return err
		}
	}

	var docs []piiDoc
	for _, ref := range refs {
		if from, ok := origins[ref]; ok {
			docs = append(docs, piiDoc{ref, from.data, agg.StatePII})
		}
		for _, e := range evts[ref] {
			if def := c.reg.eventDef(e.typ); def != nil && len(def.PII) > 0 {
				docs = append(docs, piiDoc{ref, e.data, def.PII})
			}
		}
	}
	if ctx, err = c.keysFor(ctx, q, docs, false); err != nil {
		return err
	}
	for _, ref := range refs {
		state := agg.NewState()
		if from, ok := origins[ref]; ok {
			var when sealedWhen
			if from.kind == "snapshot" {
				when = c.snapshotSealed(agg.Name, ref.namespace, ref.id, after[ref])
			}
			data, err := c.decryptFields(ctx, q, ref.namespace, ref.id, from.data, agg.StatePII, when)
			if err == nil {
				err = json.Unmarshal(data, state)
			}
			if err != nil {
				return fmt.Errorf("%s %s/%s: %w", from.kind, agg.Name, ref.id, err)
			}
		}
		version, err := c.foldStored(ctx, q, agg, ref.namespace, ref.id, state, after[ref], evts[ref], nil)
		if err != nil {
			return err
		}
		out[ref] = LoadedState{State: state, Version: version}
	}
	return nil
}

// baselines is baseline for each of refs that has one, its state as stored.
func (c *Client) baselines(ctx context.Context, q querier, agg *AggregateDef, refs []streamRef) (map[streamRef]*baseline, error) {
	if agg.FormerRecord == nil {
		return nil, nil
	}
	want, args, err := c.wantSQL([]any{c.reg.Service, agg.Name}, refs, nil)
	if err != nil {
		return nil, err
	}
	out := make(map[streamRef]*baseline, len(refs))
	rows, err := q.Query(ctx, `
		SELECT namespace, aggregate_id, version, state, recorded_at FROM `+want+` CROSS JOIN loom_baselines
		WHERE service=$1 AND aggregate_type=$2 AND namespace=w_ns AND aggregate_id=w_id`, args...)
	if err := eachRow(rows, err, func(row ScanRow) error {
		var ref streamRef
		b := &baseline{}
		if err := row.Scan(&ref.namespace, &ref.id, &b.version, &b.state, &b.recordedAt); err != nil {
			return err
		}
		out[ref] = b
		return nil
	}); err != nil {
		return nil, err
	}
	var without []streamRef
	for _, ref := range refs {
		if out[ref] == nil {
			without = append(without, ref)
		}
	}
	if len(without) == 0 {
		return out, nil
	}

	// a stream that still has its record was not migrated, or was just now:
	// baseline tells which
	if want, args, err = c.wantSQL([]any{c.reg.Service, agg.Name, agg.formerRecord()}, without, nil); err != nil {
		return nil, err
	}
	var recorded []streamRef
	rows, err = q.Query(ctx, `
		SELECT w_ns, w_id FROM `+want+`
		WHERE EXISTS(SELECT 1 FROM loom_records WHERE service=$1 AND namespace=w_ns AND record_type=$3 AND id=w_id)
		   OR EXISTS(SELECT 1 FROM loom_baselines WHERE service=$1 AND namespace=w_ns AND aggregate_type=$2 AND aggregate_id=w_id)`, args...)
	if err := eachRow(rows, err, func(row ScanRow) error {
		var ref streamRef
		if err := row.Scan(&ref.namespace, &ref.id); err != nil {
			return err
		}
		recorded = append(recorded, ref)
		return nil
	}); err != nil {
		return nil, err
	}
	for _, ref := range recorded {
		b, err := c.baseline(ctx, q, agg, ref.namespace, ref.id)
		if err != nil {
			return nil, err
		}
		if b != nil {
			out[ref] = b
		}
	}
	return out, nil
}
