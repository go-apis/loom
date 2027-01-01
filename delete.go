package loom

import (
	"context"
	"fmt"

	"github.com/google/uuid"
)

// StreamDeletion reports what DeleteStream removed and what it left for
// remediation: projections that fold this stream's event types keep any
// row NOT keyed by the stream id (row-per-event shapes, re-keyed rows)
// until they are rebuilt.
type StreamDeletion struct {
	Events      int64    `json:"events"`
	Snapshots   int64    `json:"snapshots"`
	Outbox      int64    `json:"outbox"`
	Rows        int64    `json:"rows"`
	Projections []string `json:"projections"`
}

// DeleteStream permanently removes one aggregate's history: its events,
// snapshots, outbox rows, read-model rows keyed by the stream id (the
// doc store and every @table), and — via Shred — its data key and blob
// files. This is the junk lever, for test streams and bad imports, NOT
// the erasure lever: for personal data use a tombstone event plus Shred,
// which keeps the history honest. Two things it cannot undo: events
// already published to the bus have been consumed by other services,
// and projections keying rows by anything but the stream id keep those
// rows until rebuilt — the returned Projections list names every
// projection folding this stream's event types, so the caller (or the
// console) knows what to Rebuild.
//
// It is refused while the stream's loop holds a resource that is not
// released, or is ending. A loop that declares resources stops with its
// stream, and its supervisor is not told. The resources' attempt numbers and
// barriers stay, so a stream of the same id never repeats an outside name.
//
// It is refused with ErrTransferStays if a transfer of a ledger has the id, also
// when an aggregate has it too: it deletes by id, whatever the type.
func (c *Client) DeleteStream(ctx context.Context, namespace string, id uuid.UUID) (*StreamDeletion, error) {
	ctx, leave, err := c.enter(ctx, "delete stream")
	if err != nil {
		return nil, err
	}
	defer leave()
	return c.deleteStream(ctx, namespace, id, true)
}

// PreviewDeleteStream reports what DeleteStream would remove and what
// it would leave to rebuild, and removes nothing. It runs the same
// statements in a transaction it then rolls back, so the counts are the
// delete's own; no key is shredded and no file removed.
func (c *Client) PreviewDeleteStream(ctx context.Context, namespace string, id uuid.UUID) (*StreamDeletion, error) {
	return c.deleteStream(ctx, namespace, id, false)
}

// maybeOfLedger is whether an event may be one of a ledger. It goes by the names that a ledger gives its events, and never by
// what is in them: the data may be damaged. An event that is not stored plain, as in the archive, counts whatever its name is.
// So it says yes too often, and never decides: refuseTransferDeletion does, by what the store has declared.
const maybeOfLedger = `(to_regclass('loom_ledgers') IS NOT NULL AND (archive_state<>0 OR
	type IN (aggregate_type || 'Pending', aggregate_type || 'Settled', aggregate_type || 'Failed', aggregate_type || 'Returned')))`

// serviceHasLedger is no for a service without a ledger, which then sends no statement for them, whatever its events are called. It names
// the table, so it can only be asked of a store that has it. Only if the first ledger of a store is migrated during the deletion is it left out.
const serviceHasLedger = ` AND EXISTS (SELECT 1 FROM loom_ledgers l WHERE l.service=$1)`

// deleteStream sends a service without a ledger no more statements if another service of the store has one. So the first one also
// asks for the tables of resources, which makes up for the lock, and the ledgers are asked for only if an event may be of one.
func (c *Client) deleteStream(ctx context.Context, namespace string, id uuid.UUID, forReal bool) (*StreamDeletion, error) {
	rows, err := c.db.Query(ctx, `
		SELECT DISTINCT type, to_regclass('loom_ledgers') IS NOT NULL, to_regclass('loom_resources') IS NOT NULL FROM loom_events WHERE service=$1 AND namespace=$2 AND aggregate_id=$3`,
		c.reg.Service, namespace, id)
	if err != nil {
		return nil, err
	}
	types := map[string]bool{}
	ledgers := false   // some build has declared one to this store
	resources := false // it has their tables, which are never dropped
	for rows.Next() {
		var t string
		if err := rows.Scan(&t, &ledgers, &resources); err != nil {
			rows.Close()
			return nil, err
		}
		types[t] = true
	}
	rows.Close()
	if len(types) == 0 {
		return nil, fmt.Errorf("loom: no such stream %s/%s", namespace, id)
	}

	tx, err := c.db.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	if ledgers {
		// no transfer with this id is posted between two of these statements
		if err := c.lockLog(ctx, tx); err != nil {
			return nil, err
		}
	}
	if !resources { // Migrate may have made them since
		if resources, err = resourcesKept(ctx, tx); err != nil {
			return nil, err
		}
	}
	if resources {
		if err := c.deleteStreamResources(ctx, tx, namespace, id); err != nil {
			return nil, err
		}
	}
	res := &StreamDeletion{}
	// what it removed is what counts, not what was there before: a ledger and
	// its first transfer may be new since the look above
	mayBe := maybeOfLedger
	if ledgers {
		mayBe += serviceHasLedger
	}
	rows, err = tx.Query(ctx, `
		DELETE FROM loom_events WHERE service=$1 AND namespace=$2 AND aggregate_id=$3
		RETURNING aggregate_type, `+mayBe,
		c.reg.Service, namespace, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	removed, maybe := map[string]bool{}, false
	for rows.Next() {
		var t string
		var may bool
		if err := rows.Scan(&t, &may); err != nil {
			return nil, err
		}
		removed[t] = true
		maybe = maybe || may
		res.Events++
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	rows.Close()
	if maybe {
		if err := c.refuseTransferDeletion(ctx, tx, namespace, id, removed); err != nil {
			return nil, err
		}
	}
	ct, err := tx.Exec(ctx, `
		DELETE FROM loom_snapshots WHERE service=$1 AND namespace=$2 AND aggregate_id=$3`,
		c.reg.Service, namespace, id)
	if err != nil {
		return nil, err
	}
	res.Snapshots = ct.RowsAffected()
	// unpublished and published alike: every outbox row is this stream's
	ct, err = tx.Exec(ctx, `
		DELETE FROM loom_outbox WHERE service=$1
		AND `+c.member(`envelope`, `namespace`)+`=$2 AND `+c.member(`envelope`, `aggregate_id`)+`=$3`,
		c.reg.Service, namespace, id.String())
	if err != nil {
		return nil, err
	}
	res.Outbox = ct.RowsAffected()
	// a plan held against the stream holds a command for it, payload
	// and all: it goes with the history it was planned against
	if _, err = tx.Exec(ctx, `
		DELETE FROM loom_plans WHERE service=$1 AND namespace=$2 AND target_id=$3`,
		c.reg.Service, namespace, id); err != nil {
		return nil, err
	}
	ct, err = tx.Exec(ctx, `
		DELETE FROM loom_entities WHERE service=$1 AND namespace=$2 AND id=$3`,
		c.reg.Service, namespace, id)
	if err != nil {
		return nil, err
	}
	res.Rows = ct.RowsAffected()
	for _, ts := range sortedTables(c.tables) {
		ct, err = tx.Exec(ctx, fmt.Sprintf(
			`DELETE FROM %s WHERE service=$1 AND namespace=$2 AND id=$3`, ts.def.Name),
			c.reg.Service, namespace, id)
		if err != nil {
			return nil, err
		}
		res.Rows += ct.RowsAffected()
	}
	if err := c.deleteStreamLoops(ctx, tx, namespace, id); err != nil {
		return nil, err
	}
	if forReal {
		if err := c.looksAgain(ctx, tx); err != nil {
			return nil, err
		}
		if err := tx.Commit(ctx); err != nil {
			return nil, err
		}
		// the stream's key, files, and every instance's cached DEK go the
		// way of its rows; buffered events must not fold post-delete
		if err := c.Shred(ctx, namespace, id); err != nil {
			return res, err
		}
	}

	for _, p := range c.reg.Projections {
		for _, e := range p.Events {
			if types[e] {
				res.Projections = append(res.Projections, p.Name)
				break
			}
		}
	}
	return res, nil
}
