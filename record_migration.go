package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// A record's row is its state; its events are announcements and need not
// say everything a handler wrote. So an aggregate declared in place of a
// record cannot be folded from the record's events: what they leave out
// would be gone, and what they do say may not be what the row held.
//
// Client.MigrateRecords gives each stream a baseline instead: the record's
// state, mapped to the aggregate's, at the version the row had. A fold
// starts at the baseline and applies the events after it. The record's own
// events are at or below that version, so they are in the state already and
// are never folded. The baseline is written once and not changed again.
//
// Until its record is migrated a stream has no state to answer with, and
// reading it is a RecordNotMigratedError: a command handled against less
// than the record held would write that down as the aggregate's history.

// FormerRecord declares that an aggregate was a record before, and how the
// record's state becomes the aggregate's. Set it on the AggregateDef before
// the registry is given to New, in the build that turns the record into an
// aggregate, and keep it: folds need it for as long as the streams live.
type FormerRecord struct {
	// Record is the record's name; empty means the aggregate's own.
	Record string
	// StatePII names the record's sealed state fields (RecordDef.StatePII),
	// which are opened for Map. A field the aggregate is to keep sealed is
	// named in its own StatePII.
	StatePII []string
	// Map turns the record's state, the JSON document its row holds, into
	// the aggregate's. It is called once for each record, so what it sets is
	// what later folds start from.
	Map func(record json.RawMessage) (AggregateState, error)
}

// RecordNotMigratedError is returned for a stream whose former record still
// waits for Client.MigrateRecords.
type RecordNotMigratedError struct {
	Aggregate string
	Namespace string
	ID        uuid.UUID
}

func (e *RecordNotMigratedError) Error() string {
	return fmt.Sprintf("loom: %s %s/%s is still a record: run Client.MigrateRecords for %s", e.Aggregate, e.Namespace, e.ID, e.Aggregate)
}

// baselineBatch is how many records one read of MigrateRecords covers.
const baselineBatch = 500

// recordClockSkew is how much later than its row's updated_at a record's
// own event may seem: the event has the instance's clock, the row the
// database's, from the start of the same transaction.
const recordClockSkew = time.Minute

// baseline is the state a stream starts from, opened, and the version it
// has.
type baseline struct {
	version    int
	state      []byte
	recordedAt time.Time // when the record was last written
}

// formerRecord is the name of the record the aggregate was.
func (a *AggregateDef) formerRecord() string {
	if a.FormerRecord.Record != "" {
		return a.FormerRecord.Record
	}
	return a.Name
}

// checkFormerRecord refuses a declaration that no migration can run on.
func (r *Registry) checkFormerRecord(a *AggregateDef) error {
	if a.FormerRecord == nil {
		return nil
	}
	if a.FormerRecord.Map == nil {
		return fmt.Errorf("loom: %s: FormerRecord needs a Map from the record's state", a.Name)
	}
	if r.recordDef(a.formerRecord()) != nil {
		return fmt.Errorf("loom: %s: its FormerRecord %s is still declared as a record", a.Name, a.formerRecord())
	}
	return nil
}

// checkBaselines refuses a migration to a build that has dropped the
// FormerRecord of an aggregate with baselines: it would fold the streams
// without them.
func (c *Client) checkBaselines(ctx context.Context) error {
	rows, err := c.db.Query(ctx, `SELECT DISTINCT aggregate_type FROM loom_baselines WHERE service=$1`, c.reg.Service)
	if err != nil {
		return err
	}
	defer rows.Close()
	var dropped []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return err
		}
		if a := c.reg.aggregateDef(name); a != nil && a.FormerRecord == nil {
			dropped = append(dropped, name)
		}
	}
	if err := rows.Err(); err != nil || len(dropped) == 0 {
		return err
	}
	sort.Strings(dropped)
	return fmt.Errorf("loom: %s has streams that start at a former record's state, and this build does not declare their FormerRecord: declare it and migrate again",
		strings.Join(dropped, ", "))
}

// baseline reads where a stream's fold starts, nil for its first event.
func (c *Client) baseline(ctx context.Context, q querier, agg *AggregateDef, namespace string, id uuid.UUID) (*baseline, error) {
	if agg.FormerRecord == nil {
		return nil, nil
	}
	b := &baseline{}
	err := q.QueryRow(ctx, `
		SELECT version, state, recorded_at FROM loom_baselines
		WHERE service=$1 AND namespace=$2 AND aggregate_type=$3 AND aggregate_id=$4`,
		c.reg.Service, namespace, agg.Name, id).Scan(&b.version, &b.state, &b.recordedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		// the baseline is asked for again with the record: the migration
		// may have written it since
		var pending, migrated bool
		if err := q.QueryRow(ctx, `
			SELECT EXISTS(SELECT 1 FROM loom_records WHERE service=$1 AND namespace=$2 AND record_type=$3 AND id=$4),
			       EXISTS(SELECT 1 FROM loom_baselines WHERE service=$1 AND namespace=$2 AND aggregate_type=$5 AND aggregate_id=$4)`,
			c.reg.Service, namespace, agg.formerRecord(), id, agg.Name).Scan(&pending, &migrated); err != nil {
			return nil, err
		}
		switch {
		case migrated:
			return c.baseline(ctx, q, agg, namespace, id)
		case pending:
			return nil, &RecordNotMigratedError{Aggregate: agg.Name, Namespace: namespace, ID: id}
		}
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if b.state, err = c.decryptFields(ctx, q, namespace, id, b.state, agg.StatePII, sealedWhen{}); err != nil {
		return nil, fmt.Errorf("baseline %s/%s: %w", agg.Name, id, err)
	}
	return b, nil
}

// formerRow is a record's row that MigrateRecords has something to do or
// say about.
type formerRow struct {
	namespace string
	id        uuid.UUID
	// late is set for a row written after its baseline was taken
	late bool
}

// MigrateRecords gives every stream of an aggregate that declares a
// FormerRecord its baseline: the record's state, mapped, at the version of
// the record's row. It answers how many it wrote. The row is left as it is.
//
// Run it after Migrate, once no build that still declares the record is
// running, and before the new build serves: until then the streams answer
// with a RecordNotMigratedError. Each stream is one transaction, so after an
// error or an interruption it carries on with those that are left. It may be
// run again at any time, by several clients at once: a stream that has its
// baseline keeps it, and everything written since. A record that an older
// build wrote after its baseline was taken is reported as an error when all
// others are done, and the aggregate's state stays.
func (c *Client) MigrateRecords(ctx context.Context, aggregate string) (int, error) {
	ctx, leave, err := c.enter(ctx, "migrate records")
	if err != nil {
		return 0, err
	}
	defer leave()
	agg := c.reg.aggregateDef(aggregate)
	if agg == nil || agg.FormerRecord == nil {
		return 0, fmt.Errorf("loom: %s declares no FormerRecord: there are no records to migrate", aggregate)
	}
	var after *formerRow
	var late []string
	migrated := 0
	for {
		rows, err := c.formerRows(ctx, agg, after)
		if err != nil {
			return migrated, err
		}
		for _, row := range rows {
			if row.late {
				late = append(late, row.namespace+"/"+row.id.String())
				continue
			}
			n, err := c.migrateRecord(ctx, agg, row)
			if err != nil {
				return migrated, fmt.Errorf("loom: migrate record %s %s/%s: %w", agg.formerRecord(), row.namespace, row.id, err)
			}
			migrated += n
		}
		if len(rows) < baselineBatch {
			break
		}
		after = &rows[len(rows)-1]
	}
	if n := len(late); n > 0 {
		return migrated, fmt.Errorf("loom: %d %s records were written after they became aggregates, by a build that still declares the record; the aggregates do not have those writes: %s",
			n, agg.formerRecord(), strings.Join(late[:min(n, 5)], ", "))
	}
	return migrated, nil
}

// formerRows reads the next batch, in order, of the record rows that have no
// baseline or are newer than it.
func (c *Client) formerRows(ctx context.Context, agg *AggregateDef, after *formerRow) ([]formerRow, error) {
	args := []any{c.reg.Service, agg.formerRecord(), agg.Name, baselineBatch}
	from := ""
	if after != nil {
		from = ` AND (r.namespace, r.id) > ($5, $6)`
		args = append(args, after.namespace, after.id)
	}
	rows, err := c.db.Query(ctx, `
		SELECT r.namespace, r.id, b.version IS NOT NULL FROM loom_records r
		LEFT JOIN loom_baselines b ON b.service=r.service AND b.namespace=r.namespace AND b.aggregate_type=$3 AND b.aggregate_id=r.id
		WHERE r.service=$1 AND r.record_type=$2 AND (b.version IS NULL OR r.version > b.version)`+from+`
		ORDER BY r.namespace, r.id LIMIT $4`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []formerRow
	for rows.Next() {
		var row formerRow
		if err := rows.Scan(&row.namespace, &row.id, &row.late); err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

// migrateRecord writes one stream's baseline. The record's row is locked
// first, so an older build's write is either in the baseline or later than
// it. Another client may have written the baseline since formerRows read;
// it is then left alone, and so is the rest of the stream.
func (c *Client) migrateRecord(ctx context.Context, agg *AggregateDef, row formerRow) (int, error) {
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)
	var version int
	var data []byte
	var recordedAt time.Time
	err = tx.QueryRow(ctx, `
		SELECT version, data, updated_at FROM loom_records
		WHERE service=$1 AND namespace=$2 AND record_type=$3 AND id=$4
		FOR UPDATE`,
		c.reg.Service, row.namespace, agg.formerRecord(), row.id).Scan(&version, &data, &recordedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil // deleted meanwhile
	}
	if err != nil {
		return 0, err
	}
	// Events at or below the row's version count as the record's. An
	// aggregate that ran without its FormerRecord may have used up versions
	// that state-only writes left free, and those would never be folded.
	var foreign bool
	if err := tx.QueryRow(ctx, `
		SELECT EXISTS(SELECT 1 FROM loom_events
			WHERE service=$1 AND namespace=$2 AND aggregate_type=$3 AND aggregate_id=$4 AND version<=$5 AND at>$6)`,
		c.reg.Service, row.namespace, agg.Name, row.id, version, recordedAt.Add(recordClockSkew)).Scan(&foreign); err != nil {
		return 0, err
	}
	if foreign {
		return 0, fmt.Errorf("the stream has events at or below version %d from after the record was last written: they are not the record's, and its baseline would hide them", version)
	}
	if data, err = c.decryptFields(ctx, tx, row.namespace, row.id, data, agg.FormerRecord.StatePII, sealedWhen{at: recordedAt}); err != nil {
		return 0, err
	}
	state, err := agg.FormerRecord.Map(data)
	if err != nil {
		return 0, err
	}
	if state == nil {
		return 0, errors.New("FormerRecord.Map answered no state")
	}
	sealed, err := c.sealSnapshot(ctx, tx, agg, row.namespace, row.id, state)
	if err != nil {
		return 0, err
	}
	tag, err := tx.Exec(ctx, `
		INSERT INTO loom_baselines (service, namespace, aggregate_type, aggregate_id, version, state, record_type, recorded_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
		ON CONFLICT (service, namespace, aggregate_type, aggregate_id) DO NOTHING`,
		c.reg.Service, row.namespace, agg.Name, row.id, version, sealed, agg.formerRecord(), recordedAt)
	if err != nil || tag.RowsAffected() == 0 {
		return 0, err
	}
	// a snapshot from before the baseline was folded without it
	if _, err := tx.Exec(ctx, `
		DELETE FROM loom_snapshots WHERE service=$1 AND namespace=$2 AND aggregate_type=$3 AND aggregate_id=$4`,
		c.reg.Service, row.namespace, agg.Name, row.id); err != nil {
		return 0, err
	}
	// folded even with no table to mirror it: a state that does not read
	// back stops the migration, not the first command
	state, version, err = c.loadState(ctx, tx, agg, row.namespace, row.id)
	if err != nil {
		return 0, err
	}
	if ts := c.tables[agg.Name]; ts != nil {
		args, err := ts.mirrorArgs(c.reg.Service, row.namespace, row.id, state, version)
		if err != nil {
			return 0, err
		}
		if _, err := tx.Exec(ctx, ts.mirrorUpsert, args...); err != nil {
			return 0, err
		}
	}
	return 1, tx.Commit(ctx)
}

// deleteFormerRecords removes what a deleted stream had from its former
// record: the baseline, and the record's row, from which MigrateRecords
// would otherwise make the stream again. Records still declared are left.
func (c *Client) deleteFormerRecords(ctx context.Context, tx Tx, namespace string, id uuid.UUID) (int64, error) {
	var gone int64
	for _, a := range c.reg.Aggregates {
		if a.FormerRecord == nil {
			continue
		}
		// the row first: it waits for a migration of it, whose baseline the
		// next statement then sees
		records, err := tx.Exec(ctx, `
			DELETE FROM loom_records WHERE service=$1 AND namespace=$2 AND record_type=$3 AND id=$4`,
			c.reg.Service, namespace, a.formerRecord(), id)
		if err != nil {
			return 0, err
		}
		baselines, err := tx.Exec(ctx, `
			DELETE FROM loom_baselines WHERE service=$1 AND namespace=$2 AND aggregate_type=$3 AND aggregate_id=$4`,
			c.reg.Service, namespace, a.Name, id)
		if err != nil {
			return 0, err
		}
		gone += baselines.RowsAffected() + records.RowsAffected()
	}
	return gone, nil
}
