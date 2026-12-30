package loom

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"
)

// A statement over many streams reads or writes one batch of them, so the
// number of statements follows the number of batches and not of streams.

const (
	// streamBatch is how many streams one statement reads, and how many
	// rows one writes.
	streamBatch = 256
	// rowsMaxArgs is below what either store binds to a statement (65535 on
	// PostgreSQL, 32766 on SQLite).
	rowsMaxArgs = 30000
	// rowsMaxBytes bounds a statement's text and JSON. A larger row still
	// goes, alone.
	rowsMaxBytes = 1 << 20
)

// streamRef is a stream of a type known from where it is used.
type streamRef struct {
	namespace string
	id        uuid.UUID
}

// wantSQL is a relation want(w_ns, w_id, w_after) of refs, for a statement
// that has args already, and args with what it binds. after is the version
// each ref's rows come after, nil where the statement does not ask. Join it
// first and by CROSS JOIN: SQLite then looks each ref up by its key.
func (c *Client) wantSQL(args []any, refs []streamRef, after map[streamRef]int) (string, []any, error) {
	n := len(args) + 1
	for _, r := range refs {
		// PostgreSQL refuses it, and JSON would ask for another namespace
		if !utf8.ValidString(r.namespace) || strings.Contains(r.namespace, "\x00") {
			return "", nil, fmt.Errorf("loom: namespace %q is not text", r.namespace)
		}
	}
	if c.pool == nil {
		rows := make([][3]any, len(refs))
		for i, r := range refs {
			rows[i] = [3]any{r.namespace, r.id, after[r]}
		}
		data, err := json.Marshal(rows)
		if err != nil {
			return "", nil, err
		}
		return fmt.Sprintf(`(SELECT value->>0 AS w_ns, value->>1 AS w_id, value->>2 AS w_after FROM json_each($%d)) AS want`, n), append(args, string(data)), nil
	}
	nss, ids, afters := make([]string, len(refs)), make([]uuid.UUID, len(refs)), make([]int64, len(refs))
	for i, r := range refs {
		nss[i], ids[i], afters[i] = r.namespace, r.id, int64(after[r])
	}
	return fmt.Sprintf(`unnest($%d::text[], $%d::uuid[], $%d::bigint[]) AS want(w_ns, w_id, w_after)`, n, n+1, n+2), append(args, nss, ids, afters), nil
}

// eachRow scans a query's rows with scan and closes them.
func eachRow(rows Rows, err error, scan func(ScanRow) error) error {
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		if err := scan(rows); err != nil {
			return err
		}
	}
	return rows.Err()
}

// rowInsert is an INSERT of any number of rows.
type rowInsert struct {
	into string // INSERT INTO table (columns)
	row  string // one row, with a ? for each of its arguments
	tail string // ON CONFLICT, RETURNING
}

// exec writes rows, in order.
func (r rowInsert) exec(ctx context.Context, tx executor, rows [][]any) error {
	for len(rows) > 0 {
		n := rowsPerStatement(rows)
		sql, args := r.build(rows[:n])
		if _, err := tx.Exec(ctx, sql, args...); err != nil {
			return err
		}
		rows = rows[n:]
	}
	return nil
}

// query is exec with a RETURNING clause, whose rows scan reads.
func (r rowInsert) query(ctx context.Context, q querier, rows [][]any, scan func(ScanRow) error) error {
	for len(rows) > 0 {
		n := rowsPerStatement(rows)
		sql, args := r.build(rows[:n])
		returned, err := q.Query(ctx, sql, args...)
		if err := eachRow(returned, err, scan); err != nil {
			return err
		}
		rows = rows[n:]
	}
	return nil
}

func (r rowInsert) build(rows [][]any) (string, []any) {
	var b strings.Builder
	args := make([]any, 0, len(rows)*len(rows[0]))
	b.WriteString(r.into + " VALUES ")
	parts := strings.Split(r.row, "?")
	for i, row := range rows {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(parts[0])
		for j, arg := range row {
			args = append(args, arg)
			fmt.Fprintf(&b, "$%d%s", len(args), parts[j+1])
		}
	}
	b.WriteString(" " + r.tail)
	return b.String(), args
}

func rowsPerStatement(rows [][]any) int {
	n := max(1, min(len(rows), streamBatch, rowsMaxArgs/len(rows[0])))
	size := 0
	for i, row := range rows[:n] {
		for _, arg := range row {
			switch v := arg.(type) {
			case string:
				size += len(v)
			case []byte:
				size += len(v)
			case json.RawMessage:
				size += len(v)
			}
		}
		if size > rowsMaxBytes {
			return max(1, i)
		}
	}
	return n
}
