package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// loadState folds an aggregate from its snapshot (if any), or else the
// baseline a former record left it, plus subsequent events, in explicit
// version order. Returns the current version.
func (c *Client) loadState(ctx context.Context, q querier, agg *AggregateDef, namespace string, id uuid.UUID) (AggregateState, int, error) {
	return c.foldState(ctx, q, agg, namespace, id, nil)
}

// A snapshot counts only with the shape of this build's state, and only if
// that shape was written for this version: an older build's upsert replaces
// state and version and leaves the shape of the snapshot before it. Any other
// one is as good as none, and the next due write replaces it. So is one with
// no shape, from before there was one: nothing says what its state lacks. It is
// read only for a stream that cannot be folded from its events (foldState).
const streamSnapshotSQL = `
	SELECT version, state FROM loom_snapshots
	WHERE service=$1 AND namespace=$2 AND aggregate_type=$3 AND aggregate_id=$4
	  AND shape=$5 AND shape_version=version`

// The scalar subquery still yields a lower bound when the stream has no
// snapshot of this shape. Filter by version before selecting any archived payload.
const snapshotTailSQL = `
	WITH snap AS (` + streamSnapshotSQL + `)
	SELECT true AS is_snapshot, 0 AS global_seq, version, '' AS type, 0 AS schema_version, timestamptz 'epoch' AS at, state, NULL AS packed FROM snap
	UNION ALL
	SELECT false, global_seq, version, type, schema_version, at, ` + eventPayloadSQL + ` FROM loom_events
	WHERE service=$1 AND namespace=$2 AND aggregate_type=$3 AND aggregate_id=$4
	  AND version > COALESCE((SELECT version FROM snap), 0)
	ORDER BY is_snapshot DESC, version ASC`

// oldSnapshotTailSQL has the snapshot that a build from before the shape wrote,
// and the events after it. It has no row if there is none. It is one statement on
// both stores and for whoever loads: between two, the stream could be deleted and
// made again. SQLite takes the type of a column from the first SELECT. See foldState.
const oldSnapshotTailSQL = `
	WITH snap AS (
		SELECT version, state FROM loom_snapshots
		WHERE service=$1 AND namespace=$2 AND aggregate_type=$3 AND aggregate_id=$4
		  AND COALESCE(shape_version, 0) <> version)
	SELECT false AS is_snapshot, global_seq, version, type, schema_version, at, ` + eventPayloadSQL + ` FROM loom_events
	WHERE service=$1 AND namespace=$2 AND aggregate_type=$3 AND aggregate_id=$4
	  AND version > (SELECT version FROM snap)
	UNION ALL
	SELECT true, 0, version, '', 0, now(), state, NULL FROM snap
	ORDER BY is_snapshot DESC, version ASC`

// foldState folds with one key from the snapshot to the last event: what an
// erased key opens is not mixed with what the next one does.
//
// If a value does not open, and it is not certain that it was erased, or the key
// cannot be unwrapped, a snapshot that v0.223.0 wrote after it still counts:
// v0.223.0 loads the stream from it, and needs no key if nothing in it is sealed.
// If that load fails, the error is the one that v0.223.0 answers, and the KeyWrapper
// is not asked again for the key that it has just refused.
// Nothing says what such a state lacks, so nobody may keep it as one that was
// folded from the events: source.old says so.
//
// Whether it is such a failure foldStateOnce says itself, in source.shut. The error
// of the load is not asked: it can be the service's, and answer only once.
func (c *Client) foldState(ctx context.Context, q querier, agg *AggregateDef, namespace string, id uuid.UUID, source *foldSource) (state AggregateState, version int, err error) {
	if source == nil {
		source = &foldSource{protected: true} // so that no event is looked up for it
	}
	err = c.withOneKey(ctx, func(ctx context.Context) (err error) {
		source.old, source.shut = false, nil
		state, version, err = c.foldStateOnce(ctx, q, agg, namespace, id, source, false)
		_, unopened := source.shut.(*unopenedError)
		unwrap, refused := source.shut.(*unwrapError)
		if agg.SnapshotEvery > 0 && (unopened || refused) {
			if s, v, failed := c.foldStateOnce(context.WithValue(ctx, keyRefused{}, unwrap), q, agg, namespace, id, source, true); failed != errNoOldSnapshot {
				state, version, err, source.old = s, v, failed, failed == nil
			}
		}
		return err
	})
	return state, version, err
}

// errNoOldSnapshot is that a stream has no snapshot of v0.223.0 to load.
var errNoOldSnapshot = errors.New("loom: no old snapshot")

func (c *Client) foldStateOnce(ctx context.Context, q querier, agg *AggregateDef, namespace string, id uuid.UUID, source *foldSource, old bool) (AggregateState, int, error) {
	state := agg.NewState()
	version := 0

	var snap []byte
	var snapVersion int
	restore := func(snap []byte) error {
		data, err := c.decryptFields(ctx, q, namespace, id, snap, agg.StatePII, c.snapshotSealed(agg.Name, namespace, id, snapVersion))
		source.shut = err
		if err == nil {
			err = json.Unmarshal(data, state)
		}
		if err != nil {
			return fmt.Errorf("snapshot %s/%s: %w", agg.Name, id, err)
		}
		return nil
	}

	base, err := c.baseline(ctx, q, agg, namespace, id)
	if err != nil {
		return nil, 0, err
	}
	snapshots := agg.SnapshotEvery > 0 && source.each == nil
	if old && (!snapshots || base != nil) {
		// v0.223.0 kept no baseline, and a fold that sees every version
		// starts from the first
		return nil, 0, errNoOldSnapshot
	}
	combined := snapshots && (old || base == nil && nativePGTx(q) != nil)
	if snapshots && !combined {
		err := q.QueryRow(ctx, streamSnapshotSQL, c.reg.Service, namespace, agg.Name, id, snapshotShape(agg, state)).Scan(&snapVersion, &snap)
		switch {
		case err == nil && base != nil && snapVersion <= base.version:
			// folded without the baseline
		case err == nil:
			if err := restore(snap); err != nil {
				return nil, 0, err
			}
			version = snapVersion
		case errors.Is(err, pgx.ErrNoRows):
		default:
			return nil, 0, err
		}
	}

	if base != nil && version == 0 {
		if err := json.Unmarshal(base.state, state); err != nil {
			return nil, 0, fmt.Errorf("baseline %s/%s: %w", agg.Name, id, err)
		}
		version = base.version
		if source != nil && source.each != nil {
			if err := source.each(state, version); err != nil {
				return nil, 0, err
			}
		}
	}

	var rows Rows
	// When an event was sealed matters only to what opens it. A long stream is
	// loaded faster without.
	at := ""
	if slices.ContainsFunc(c.reg.Events, func(e *EventDef) bool { return len(e.PII) > 0 }) {
		at = "at, "
	}
	if old {
		rows, err = q.Query(ctx, oldSnapshotTailSQL, c.reg.Service, namespace, agg.Name, id)
	} else if combined {
		rows, err = q.Query(ctx, snapshotTailSQL, c.reg.Service, namespace, agg.Name, id, snapshotShape(agg, state))
	} else {
		rows, err = q.Query(ctx, `
			SELECT global_seq, version, type, schema_version, `+at+eventPayloadSQL+` FROM loom_events
			WHERE service=$1 AND namespace=$2 AND aggregate_type=$3 AND aggregate_id=$4 AND version > $5
			ORDER BY version ASC`,
			c.reg.Service, namespace, agg.Name, id, version)
	}
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	type archive struct {
		index  int
		seq    int64
		packed []byte
	}
	var evts []streamEvent
	var archives []archive
	var hasSnapshot bool
	for rows.Next() {
		var e streamEvent
		var packed []byte
		var isSnapshot bool
		switch {
		case combined:
			err = rows.Scan(&isSnapshot, &e.seq, &e.v, &e.typ, &e.sv, &e.at, &e.data, &packed)
		case at == "":
			err = rows.Scan(&e.seq, &e.v, &e.typ, &e.sv, &e.data, &packed)
		default:
			err = rows.Scan(&e.seq, &e.v, &e.typ, &e.sv, &e.at, &e.data, &packed)
		}
		if err != nil {
			return nil, 0, err
		}
		if isSnapshot {
			hasSnapshot, snapVersion, snap = true, e.v, e.data
			continue
		}
		source.last = e.seq
		if !source.protected {
			def := c.reg.eventDef(e.typ)
			source.protected = def == nil || len(def.PII) != 0
		}
		if e.data == nil {
			archives = append(archives, archive{index: len(evts), seq: e.seq, packed: packed})
		}
		evts = append(evts, e)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	// Snapshot and event decryption can query the same transaction for a
	// key. Drain and close the result before either, including on a pool
	// limited to one connection.
	rows.Close()
	if old && !hasSnapshot {
		return nil, 0, errNoOldSnapshot
	}
	if hasSnapshot {
		if err := restore(snap); err != nil {
			return nil, 0, err
		}
		version = snapVersion
	}
	for _, archive := range archives {
		evts[archive.index].data, err = c.payload(ctx, archive.seq, nil, archive.packed)
		if err != nil {
			return nil, 0, err
		}
	}
	if version, err = c.foldStored(ctx, q, agg, namespace, id, state, version, evts, source); err != nil {
		return nil, 0, err
	}
	return state, version, nil
}

// streamEvent is one event of a stream as the log holds it.
type streamEvent struct {
	v, sv int
	seq   int64
	at    time.Time // when it was sealed, if the query asked
	typ   string
	data  []byte
}

// foldStored folds a stream's events into state, which is at version, and
// returns the version it leaves it at.
func (c *Client) foldStored(ctx context.Context, q querier, agg *AggregateDef, namespace string, id uuid.UUID, state AggregateState, version int, evts []streamEvent, source *foldSource) (int, error) {
	p := c.perf()
	var start time.Time
	if p != nil && len(evts) > 0 {
		start = time.Now()
	}
	for _, e := range evts {
		data, err := c.decryptEventData(ctx, q, namespace, id, e.typ, e.data, sealedWhen{seq: e.seq, at: e.at})
		if err != nil {
			if source != nil {
				source.shut = err
			}
			return 0, err
		}
		payload, err := c.decode(ctx, e.typ, e.sv, data)
		if err != nil {
			return 0, err
		}
		if err := state.Fold(e.typ, payload); err != nil {
			return 0, fmt.Errorf("fold %s at version %d: %w", e.typ, e.v, err)
		}
		version = e.v
		if source != nil && source.each != nil {
			if err := source.each(state, version); err != nil {
				return 0, err
			}
		}
	}
	if !start.IsZero() {
		p.workload(agg.Name, PerfWorkload{Replays: 1, Events: int64(len(evts)), ReplayMS: float64(time.Since(start)) / float64(time.Millisecond)})
	}
	return version, nil
}

// sealSnapshot seals state's StatePII fields for agg's snapshot. Like
// encryptFields generally, this may mint or unwrap the stream's data key
// through KeyWrapper — a call that can reach a KMS over the network — so
// the caller (handleCommand) does this before appendEvents takes the
// service's log lock, never after: the lock is held for the rest of that
// transaction, so an encryptFields call made once it's taken would hang
// every other dispatch behind it for as long as the KMS call runs.
func (c *Client) sealSnapshot(ctx context.Context, tx Tx, agg *AggregateDef, namespace string, id uuid.UUID, state AggregateState) ([]byte, error) {
	data, err := json.Marshal(state)
	if err != nil {
		return nil, err
	}
	return c.encryptFields(ctx, tx, namespace, id, data, agg.StatePII)
}

const upsertSnapshotSQL = `
	INSERT INTO loom_snapshots (service, namespace, aggregate_type, aggregate_id, version, state, shape, shape_version)
	VALUES ($1,$2,$3,$4,$5,$6,$7,$5)
	ON CONFLICT (service, namespace, aggregate_type, aggregate_id)
	DO UPDATE SET version = EXCLUDED.version, state = EXCLUDED.state,
		shape = EXCLUDED.shape, shape_version = EXCLUDED.shape_version`

// writeSnapshot persists data — already sealed by sealSnapshot — as agg's
// snapshot at version, with the shape of the state it was sealed from.
func (c *Client) writeSnapshot(ctx context.Context, tx Tx, agg *AggregateDef, namespace string, id uuid.UUID, data []byte, version int, shape string) error {
	_, err := tx.Exec(ctx, upsertSnapshotSQL, c.reg.Service, namespace, agg.Name, id, version, data, shape)
	return err
}
