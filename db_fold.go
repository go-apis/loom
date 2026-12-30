package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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

const streamSnapshotSQL = `
	SELECT version, state FROM loom_snapshots
	WHERE service=$1 AND namespace=$2 AND aggregate_type=$3 AND aggregate_id=$4`

// The scalar subquery still yields a lower bound when the stream has no
// snapshot. Filter by version before selecting any archived payload.
const snapshotTailSQL = `
	WITH snap AS (` + streamSnapshotSQL + `)
	SELECT true AS is_snapshot, 0 AS global_seq, version, '' AS type, 0 AS schema_version, state, NULL AS packed FROM snap
	UNION ALL
	SELECT false, global_seq, version, type, schema_version, ` + eventPayloadSQL + ` FROM loom_events
	WHERE service=$1 AND namespace=$2 AND aggregate_type=$3 AND aggregate_id=$4
	  AND version > COALESCE((SELECT version FROM snap), 0)
	ORDER BY is_snapshot DESC, version ASC`

func (c *Client) foldState(ctx context.Context, q querier, agg *AggregateDef, namespace string, id uuid.UUID, source *foldSource) (AggregateState, int, error) {
	state := agg.NewState()
	version := 0

	var snap []byte
	var snapVersion int
	restore := func(snap []byte) error {
		data, err := c.decryptFields(ctx, q, namespace, id, snap, agg.StatePII)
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
	snapshots := agg.SnapshotEvery > 0 && (source == nil || source.each == nil)
	combined := snapshots && base == nil && nativePGTx(q) != nil
	if snapshots && !combined {
		err := q.QueryRow(ctx, streamSnapshotSQL, c.reg.Service, namespace, agg.Name, id).Scan(&snapVersion, &snap)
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
	if combined {
		rows, err = q.Query(ctx, snapshotTailSQL, c.reg.Service, namespace, agg.Name, id)
	} else {
		rows, err = q.Query(ctx, `
			SELECT global_seq, version, type, schema_version, `+eventPayloadSQL+` FROM loom_events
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
		var seq int64
		var packed []byte
		var isSnapshot bool
		if combined {
			err = rows.Scan(&isSnapshot, &seq, &e.v, &e.typ, &e.sv, &e.data, &packed)
		} else {
			err = rows.Scan(&seq, &e.v, &e.typ, &e.sv, &e.data, &packed)
		}
		if err != nil {
			return nil, 0, err
		}
		if isSnapshot {
			hasSnapshot, snapVersion, snap = true, e.v, e.data
			continue
		}
		if source != nil {
			source.last = seq
			if def := c.reg.eventDef(e.typ); def == nil || len(def.PII) != 0 {
				source.protected = true
			}
		}
		if e.data == nil {
			archives = append(archives, archive{index: len(evts), seq: seq, packed: packed})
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
		data, err := c.decryptEventData(ctx, q, namespace, id, e.typ, e.data)
		if err != nil {
			return 0, err
		}
		payload, err := c.decode(e.typ, e.sv, data)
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

// writeSnapshot persists data — already sealed by sealSnapshot — as agg's
// snapshot at version.
func (c *Client) writeSnapshot(ctx context.Context, tx Tx, agg *AggregateDef, namespace string, id uuid.UUID, data []byte, version int) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO loom_snapshots (service, namespace, aggregate_type, aggregate_id, version, state)
		VALUES ($1,$2,$3,$4,$5,$6)
		ON CONFLICT (service, namespace, aggregate_type, aggregate_id)
		DO UPDATE SET version = EXCLUDED.version, state = EXCLUDED.state`,
		c.reg.Service, namespace, agg.Name, id, version, data)
	return err
}
