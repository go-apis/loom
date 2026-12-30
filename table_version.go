package loom

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// Every @table aggregate mirror carries the stream version its row was
// folded to, in a column the runtime owns (it is not in TableDef.Columns,
// so code generated before it existed works unchanged). The command's
// upsert writes state and version in one statement and a list read selects
// both from one row, so a Row's Version is always that of its Data.

const mirrorVersionColumn = "loom_version"

// mirrorVersionPage bounds how many unversioned rows Migrate lists at once.
const mirrorVersionPage = 500

// mirror marks ts as an aggregate mirror and builds the SQL that writes a
// version: each takes upsertArgs plus the version.
func (ts *tableSQL) mirror(agg *AggregateDef) {
	def := *ts.def
	def.Columns = append(slices.Clone(def.Columns), TableColumn{Name: mirrorVersionColumn, Type: "bigint"})
	ts.agg = agg
	ts.mirrorUpsert = tableUpsert(&def)
	into, conflict := tableUpsertParts(&def)
	ts.mirrorRows = rowInsert{into: into, row: "(" + strings.Repeat("?, ", 3+len(def.Columns)) + "now())", tail: conflict}
	// a backfill never overwrites what a concurrent command mirrored
	ts.mirrorFill = ts.mirrorUpsert + fmt.Sprintf(" WHERE %[1]s.%[2]s IS NULL OR %[1]s.%[2]s < EXCLUDED.%[2]s", def.Name, mirrorVersionColumn)
	var sets []string
	for i, col := range def.Columns {
		sets = append(sets, fmt.Sprintf("%s = $%d", quoteIdent(col.Name), i+4))
	}
	ts.mirrorStamp = fmt.Sprintf(`UPDATE %s SET %s WHERE service=$1 AND namespace=$2 AND id=$3 AND %s IS NULL`,
		def.Name, strings.Join(sets, ", "), mirrorVersionColumn)
	if !ts.sqlite {
		ts.selectDoc = strings.Replace(ts.selectDoc, tableDoc(false), tableDoc(true), 1)
	}
}

// tableDoc is the whole-row document of a Postgres @table row t.
func tableDoc(versioned bool) string {
	doc := "to_jsonb(t) - 'service' - 'namespace' - 'id' - 'updated_at'"
	if versioned {
		doc += " - '" + mirrorVersionColumn + "'"
	}
	return doc
}

// mirrorArgs is upsertArgs with the version the state was folded to.
func (ts *tableSQL) mirrorArgs(service, namespace string, id uuid.UUID, state EntityState, version int) ([]any, error) {
	args, err := ts.upsertArgs(service, namespace, id, state)
	if err != nil {
		return nil, err
	}
	return append(args, version), nil
}

// migrateMirrorVersion adds the version column to an aggregate mirror and
// the triggers that keep it right under a writer that does not know it.
func (c *Client) migrateMirrorVersion(ctx context.Context, ts *tableSQL) error {
	if ts.agg == nil {
		return nil
	}
	live, err := c.liveColumns(ctx, ts.def.Name)
	if err != nil {
		return err
	}
	if typ, ok := live[mirrorVersionColumn]; !ok {
		add := `ALTER TABLE %s ADD COLUMN IF NOT EXISTS %s bigint`
		if c.pool == nil {
			add = `ALTER TABLE %s ADD COLUMN %s bigint`
		}
		if _, err := c.db.Exec(ctx, fmt.Sprintf(add, ts.def.Name, mirrorVersionColumn)); err != nil {
			return fmt.Errorf("loom: add %s.%s: %w", ts.def.Name, mirrorVersionColumn, err)
		}
	} else if typ != "bigint" {
		return fmt.Errorf("loom: %s.%s is %s, loom wants bigint", ts.def.Name, mirrorVersionColumn, typ)
	}
	if err := c.installMirrorTriggers(ctx, ts); err != nil {
		return fmt.Errorf("loom: version triggers on %s: %w", ts.def.Name, err)
	}
	return nil
}

// installMirrorTriggers covers an instance of an older loom, still running
// during a rollout or rolled back to: it upserts the state and leaves the
// version unset or unchanged. Its events are already appended in the same
// transaction, so the stream's last version is the one it folded to. A
// write that carries its version never runs the trigger body, and a row
// written by hand for a stream with no events gets no version.
func (c *Client) installMirrorTriggers(ctx context.Context, ts *tableSQL) error {
	table, col := ts.def.Name, mirrorVersionColumn
	aggregate := "'" + strings.ReplaceAll(ts.agg.Name, "'", "''") + "'"
	if c.pool == nil {
		for _, t := range []struct{ op, when string }{
			{"insert", "NEW." + col + " IS NULL"},
			{"update", "NEW." + col + " IS OLD." + col},
		} {
			if _, err := c.db.Exec(ctx, fmt.Sprintf(`CREATE TRIGGER IF NOT EXISTS %[1]s_version_%[2]s AFTER %[2]s ON %[1]s WHEN %[3]s BEGIN
				UPDATE %[1]s SET %[4]s = coalesce((SELECT max(version) FROM loom_events
					WHERE service=NEW.service AND namespace=NEW.namespace AND aggregate_type=%[5]s AND aggregate_id=NEW.id), NEW.%[4]s)
				WHERE service=NEW.service AND namespace=NEW.namespace AND id=NEW.id;
				END`, table, t.op, t.when, col, aggregate)); err != nil {
				return err
			}
		}
		return nil
	}
	var schema string
	if err := c.db.QueryRow(ctx, "SELECT current_schema()").Scan(&schema); err != nil {
		return err
	}
	if _, err := c.db.Exec(ctx, fmt.Sprintf(`CREATE OR REPLACE FUNCTION loom_mirror_version() RETURNS trigger
		LANGUAGE plpgsql SET search_path = pg_catalog, %[1]s, pg_temp AS $$
		BEGIN
			NEW.%[2]s := coalesce((SELECT max(version) FROM loom_events
				WHERE service=NEW.service AND namespace=NEW.namespace AND aggregate_type=TG_ARGV[0] AND aggregate_id=NEW.id), NEW.%[2]s);
			RETURN NEW;
		END; $$`, pgx.Identifier{schema}.Sanitize(), col)); err != nil {
		return err
	}
	for _, t := range []struct{ name, op, when string }{
		{"loom_version_insert", "INSERT", "NEW." + col + " IS NULL"},
		{"loom_version_update", "UPDATE", "NEW." + col + " IS NOT DISTINCT FROM OLD." + col},
	} {
		// CREATE TRIGGER blocks writers: only when it is missing
		var exists bool
		if err := c.db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_trigger WHERE tgrelid=to_regclass($1) AND tgname=$2)`, table, t.name).Scan(&exists); err != nil {
			return err
		}
		if exists {
			continue
		}
		if _, err := c.db.Exec(ctx, fmt.Sprintf(`CREATE TRIGGER %s BEFORE %s ON %s FOR EACH ROW WHEN (%s) EXECUTE FUNCTION loom_mirror_version(%s)`,
			t.name, t.op, table, t.when, aggregate)); err != nil {
			return err
		}
	}
	return nil
}

// backfillMirrorVersions stamps the rows mirrored before the version column
// existed (stampMirrorVersion). A row whose stream has no events is not a
// state of any aggregate: DeleteStream removes the row with the stream, so
// it was written by hand or its events were removed by hand. No version is
// true of it, so once every other row is stamped it is reported, and left
// as it is.
func (c *Client) backfillMirrorVersions(ctx context.Context) error {
	var orphans []string
	for _, ts := range sortedTables(c.tables) {
		if ts.agg == nil {
			continue
		}
		var last mirrorRow
		for {
			page, err := c.unversionedRows(ctx, ts, last)
			if err != nil {
				return fmt.Errorf("loom: backfill %s versions: %w", ts.def.Name, err)
			}
			for _, row := range page {
				if err := c.stampMirrorVersion(ctx, ts, row); err != nil {
					return fmt.Errorf("loom: backfill %s version of %s/%s: %w", ts.agg.Name, row.ns, row.id, err)
				}
			}
			if len(page) < mirrorVersionPage {
				break
			}
			last = page[len(page)-1]
		}
		// read again rather than collected above: a stream deleted while
		// Migrate ran took its row with it
		left, err := c.unversionedRows(ctx, ts, mirrorRow{})
		if err != nil {
			return fmt.Errorf("loom: backfill %s versions: %w", ts.def.Name, err)
		}
		for i, row := range left {
			if i == 5 {
				orphans = append(orphans, ts.def.Name+" has more")
				break
			}
			orphans = append(orphans, fmt.Sprintf("%s %s/%s", ts.def.Name, row.ns, row.id))
		}
	}
	if len(orphans) > 0 {
		return fmt.Errorf(
			"loom: aggregate rows with no events, so no version (delete each row, or restore its events, then Migrate):\n  - %s",
			strings.Join(orphans, "\n  - "))
	}
	return nil
}

type mirrorStream struct {
	ns string
	id uuid.UUID
}

// mirrorRow is an unversioned row and the document of the state it holds.
type mirrorRow struct {
	mirrorStream
	doc []byte
}

func (c *Client) unversionedRows(ctx context.Context, ts *tableSQL, after mirrorRow) ([]mirrorRow, error) {
	doc := tableDoc(true)
	if ts.sqlite {
		doc = sqliteTableDoc(ts.def)
	}
	rows, err := c.db.Query(ctx, fmt.Sprintf(`SELECT namespace, id, %s FROM %s t
		WHERE service=$1 AND (namespace, id) > ($2, $3) AND %s IS NULL
		ORDER BY namespace, id LIMIT %d`, doc, ts.def.Name, mirrorVersionColumn, mirrorVersionPage),
		c.reg.Service, after.ns, after.id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []mirrorRow
	for rows.Next() {
		var row mirrorRow
		if err := rows.Scan(&row.ns, &row.id, &row.doc); err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

// stampMirrorVersion gives a row the version of the state it holds: the
// last one whose fold is that state. That is nearly always the stream's
// head; a row that fell behind its stream keeps its state, at the version
// it stopped at. A row no version folds to (the fold or the columns changed
// since it was written) has no version to find, so it takes the head's
// state and version together. updated_at is kept: the aggregate did not
// change. Each write needs the row still unversioned, so a command that
// writes it meanwhile wins, and one deleted meanwhile stays deleted.
func (c *Client) stampMirrorVersion(ctx context.Context, ts *tableSQL, row mirrorRow) error {
	state, head, err := c.loadState(ctx, c.db, ts.agg, row.ns, row.id)
	if err != nil || head == 0 {
		return err
	}
	at := 0
	stored := ts.agg.NewState()
	if json.Unmarshal(row.doc, stored) == nil { // else no fold wrote it as it is
		want, err := ts.columnJSON(stored)
		if err != nil {
			return err
		}
		match := func(state AggregateState, version int) error {
			got, err := ts.columnJSON(state)
			if err == nil && bytes.Equal(got, want) {
				at = version
			}
			return err
		}
		if err := match(state, head); err != nil {
			return err
		}
		if at == 0 {
			if _, _, err := c.foldState(ctx, c.db, ts.agg, row.ns, row.id, &foldSource{each: match}); err != nil {
				return err
			}
		}
	}
	if at > 0 {
		_, err := c.db.Exec(ctx, fmt.Sprintf(`UPDATE %s SET %[2]s=$4 WHERE service=$1 AND namespace=$2 AND id=$3 AND %[2]s IS NULL`,
			ts.def.Name, mirrorVersionColumn), c.reg.Service, row.ns, row.id, at)
		return err
	}
	args, err := ts.mirrorArgs(c.reg.Service, row.ns, row.id, state, head)
	if err != nil {
		return err
	}
	_, err = c.db.Exec(ctx, ts.mirrorStamp, args...)
	return err
}

// columnJSON is what a state puts in the table's columns, in one form
// whether the state was folded or read back from a row: times to the
// microsecond a column holds, JSON object keys in order.
func (ts *tableSQL) columnJSON(state EntityState) ([]byte, error) {
	vals := slices.Clone(ts.def.Values(state))
	for i, v := range vals {
		switch v := v.(type) {
		case error: // JSONValue's marshal failure
			return nil, fmt.Errorf("loom: %s.%s: %w", ts.def.Name, ts.def.Columns[i].Name, v)
		case time.Time:
			vals[i] = v.UTC().Truncate(time.Microsecond)
		case *time.Time:
			if v != nil {
				vals[i] = v.UTC().Truncate(time.Microsecond)
			}
		}
	}
	raw, err := json.Marshal(vals)
	if err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var plain any
	if err := dec.Decode(&plain); err != nil {
		return nil, err
	}
	return json.Marshal(plain)
}
