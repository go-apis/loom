package loom

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
)

// An aggregate's @table starts empty when the aggregate already has
// history, and Migrate fills it from the streams. loom_table_fills keeps,
// for each such table, that the fill is owed, how many rows its finished
// batches wrote, and when it completed. The record is written before the
// table is created and completed after the last batch, so a Migrate stopped
// anywhere between leaves a fill that the next one takes up.

// tableFillBatch bounds how many streams Migrate lists at once, and so how
// much of a fill is not yet on record when it stops.
const tableFillBatch = 500

// oweTableFill records that an aggregate's table is to be filled, before
// the table is created. A table that is there with no record was made by a
// loom that kept none, and may have been left half filled: it is owed one
// pass, which loads only the streams that have no current row.
func (c *Client) oweTableFill(ctx context.Context, ts *tableSQL, existed bool) error {
	if ts.agg == nil {
		return nil
	}
	if !existed {
		// a table made anew is empty, whatever was on record for the last one
		if _, err := c.db.Exec(ctx, `DELETE FROM loom_table_fills WHERE table_name=$1`, ts.def.Name); err != nil {
			return fmt.Errorf("loom: record fill of %s: %w", ts.def.Name, err)
		}
	}
	if _, err := c.db.Exec(ctx, `INSERT INTO loom_table_fills (service, table_name) VALUES ($1, $2) ON CONFLICT DO NOTHING`,
		c.reg.Service, ts.def.Name); err != nil {
		return fmt.Errorf("loom: record fill of %s: %w", ts.def.Name, err)
	}
	return nil
}

// fillAggregateTables finishes every fill still owed. Entity tables have
// none: their remediation is projection Rebuild.
func (c *Client) fillAggregateTables(ctx context.Context) error {
	for _, ts := range sortedTables(c.tables) {
		if ts.agg == nil {
			continue
		}
		var completed bool
		if err := c.db.QueryRow(ctx, `SELECT completed_at IS NOT NULL FROM loom_table_fills WHERE service=$1 AND table_name=$2`,
			c.reg.Service, ts.def.Name).Scan(&completed); err != nil {
			return fmt.Errorf("loom: fill %s: %w", ts.def.Name, err)
		}
		if completed {
			continue
		}
		// a stream with a former record's baseline may have no event
		for _, source := range []string{"loom_events", "loom_baselines"} {
			if err := c.fillAggregateTable(ctx, ts, source); err != nil {
				return fmt.Errorf("loom: fill %s: %w", ts.def.Name, err)
			}
		}
		if _, err := c.db.Exec(ctx, `UPDATE loom_table_fills SET completed_at=now(), updated_at=now() WHERE service=$1 AND table_name=$2`,
			c.reg.Service, ts.def.Name); err != nil {
			return fmt.Errorf("loom: record fill of %s: %w", ts.def.Name, err)
		}
	}
	return nil
}

// fillAggregateTable goes through the streams that source holds, a batch at
// a time, and writes the row of each that has none or one behind it. Every
// run starts at the first stream: the rows say which are done, and an
// instance that does not know the table may have written since to a stream
// the last run was past.
func (c *Client) fillAggregateTable(ctx context.Context, ts *tableSQL, source string) error {
	var ns *string
	for {
		// one namespace at a time, so that each batch is a range of the
		// source's stream index
		query, args := `SELECT min(namespace) FROM `+source+` WHERE service=$1`, []any{c.reg.Service}
		if ns != nil {
			query, args = query+` AND namespace > $2`, append(args, *ns)
		}
		if err := c.db.QueryRow(ctx, query, args...).Scan(&ns); err != nil {
			return err
		}
		if ns == nil {
			return nil
		}
		var after *uuid.UUID
		for {
			batch, err := c.tableFillBatch(ctx, ts, source, *ns, after)
			if err != nil {
				return err
			}
			filled := 0
			for _, s := range batch {
				if s.current {
					continue
				}
				wrote, err := c.fillStream(ctx, ts, *ns, s.id)
				if err != nil {
					return fmt.Errorf("%s %s/%s: %w", ts.agg.Name, *ns, s.id, err)
				}
				if wrote {
					filled++
				}
			}
			if filled > 0 {
				if _, err := c.db.Exec(ctx, `UPDATE loom_table_fills SET rows_filled=rows_filled+$3, updated_at=now() WHERE service=$1 AND table_name=$2`,
					c.reg.Service, ts.def.Name, filled); err != nil {
					return err
				}
			}
			if len(batch) < tableFillBatch {
				break
			}
			after = &batch[len(batch)-1].id
		}
	}
}

// tableFillStream is a stream, and whether its row is at its last version.
// A row with no version yet is left to backfillMirrorVersions.
type tableFillStream struct {
	id      uuid.UUID
	current bool
}

func (c *Client) tableFillBatch(ctx context.Context, ts *tableSQL, source, ns string, after *uuid.UUID) ([]tableFillStream, error) {
	args, from := []any{c.reg.Service, ns, ts.agg.Name}, ""
	if after != nil {
		args, from = append(args, *after), " AND aggregate_id > $4"
	}
	rows, err := c.db.Query(ctx, fmt.Sprintf(`
		SELECT s.aggregate_id, t.id IS NOT NULL AND coalesce(t.%s >= s.head, true)
		FROM (SELECT aggregate_id, max(version) AS head FROM %s
			WHERE service=$1 AND namespace=$2 AND aggregate_type=$3%s
			GROUP BY aggregate_id ORDER BY aggregate_id LIMIT %d) s
		LEFT JOIN %s t ON t.service=$1 AND t.namespace=$2 AND t.id=s.aggregate_id
		ORDER BY s.aggregate_id`, mirrorVersionColumn, source, from, tableFillBatch, ts.def.Name), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []tableFillStream
	for rows.Next() {
		var s tableFillStream
		if err := rows.Scan(&s.id, &s.current); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// fillStream loads a stream (snapshot + events) and writes its row, unless
// a command wrote a newer one meanwhile. A stream whose record is still to
// be migrated is left to MigrateRecords.
func (c *Client) fillStream(ctx context.Context, ts *tableSQL, ns string, id uuid.UUID) (wrote bool, err error) {
	state, version, err := c.loadState(ctx, c.db, ts.agg, ns, id)
	var pending *RecordNotMigratedError
	if errors.As(err, &pending) {
		return false, nil
	}
	if err != nil || version == 0 {
		return false, err
	}
	args, err := ts.mirrorArgs(c.reg.Service, ns, id, state, version)
	if err != nil {
		return false, err
	}
	tag, err := c.db.Exec(ctx, ts.mirrorFill, args...)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() > 0, nil
}
