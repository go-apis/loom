package loom

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/google/uuid"
)

// LoopWait is a wait and the @loop instance that holds it: the Data of a
// row QueryWaits answers.
type LoopWait struct {
	Aggregate string    `json:"aggregate"`
	Namespace string    `json:"namespace"`
	ID        uuid.UUID `json:"id"`
	Wait
}

// ListWaits is the list read of the waits of a @loop aggregate, for Every
// and Pages. An empty aggregate reads those of all of them.
func (c *Client) ListWaits(aggregate string) ListRead {
	return func(ctx context.Context, q Query) ([]Row, error) { return c.QueryWaits(ctx, aggregate, q) }
}

// QueryWaits lists the waits that instances of a @loop aggregate hold, one
// row a wait, with a LoopWait as its Data. An empty aggregate reads those
// of all of them. The waits loom keeps itself are among them: declared
// deadlines, parked loops, approvals, agents and operations.
//
// q.Namespace or q.AllNamespaces is required. Filters take the field
// deadline, an RFC 3339 time, with eq, ne, gt, gte, lt or lte; a wait is
// overdue at t when its deadline is lte t (Wait.Expired). A wait recorded
// with no deadline matches no filter.
//
// OrderBy is "deadline" or "-deadline", and waits that tie follow by ID.
// A wait has no updated_at (Row.UpdatedAt is zero), so with no OrderBy, or
// "updated_at", the order is the row ID alone. That one never changes: a
// walk in it reads every wait held throughout once, even one given another
// deadline meanwhile. Fields is not supported.
//
// The row ID names the instance and the wait, and is the same for as long
// as the instance holds a wait of that name. Treat it as opaque. Callers
// must authorize the scope they read.
func (c *Client) QueryWaits(ctx context.Context, aggregate string, q Query) ([]Row, error) {
	if aggregate != "" && c.looping(aggregate) == nil {
		return nil, fmt.Errorf("loom: %s declares no @loop: a wait belongs to a loop", aggregate)
	}
	query, args, err := waitsSQL(c.reg.Service, aggregate, q, c.pool == nil)
	if err != nil {
		return nil, err
	}
	rows, err := c.db.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Row
	for rows.Next() {
		var (
			w        LoopWait
			deadline string
		)
		if err := rows.Scan(&w.Aggregate, &w.Namespace, &w.ID, &w.Name, &w.Owner, &deadline); err != nil {
			return nil, err
		}
		if w.Deadline, err = time.Parse(waitDeadlineLayout, deadline); err != nil {
			return nil, fmt.Errorf("loom: invalid workflow wait metadata: %w", err)
		}
		data, err := json.Marshal(w)
		if err != nil {
			return nil, err
		}
		out = append(out, Row{ID: w.rowID(), Namespace: w.Namespace, Data: data})
	}
	return out, rows.Err()
}

// rowID names the wait in one text. Only the name, which comes last, can
// hold a slash.
func (w LoopWait) rowID() string {
	return w.Aggregate + "/" + url.QueryEscape(w.Namespace) + "/" + w.ID.String() + "/" + w.Name
}

func parseWaitRowID(s string) (w LoopWait, err error) {
	parts := strings.SplitN(s, "/", 4)
	if len(parts) != 4 {
		return w, fmt.Errorf("loom: cursor: %q is not the ID of a wait", s)
	}
	w.Aggregate, w.Name = parts[0], parts[3]
	if w.Namespace, err = url.QueryUnescape(parts[1]); err == nil {
		w.ID, err = uuid.Parse(parts[2])
	}
	if err != nil {
		return w, fmt.Errorf("loom: cursor: %q is not the ID of a wait: %w", s, err)
	}
	return w, nil
}

// waitDeadlineLayout is a deadline as the wait query compares it: in UTC
// and of fixed width, so text order is time order. Deadlines are stored in
// JSON to the nanosecond, which neither store's own timestamps keep.
const waitDeadlineLayout = "2006-01-02T15:04:05.000000000"

func waitDeadlineKey(at time.Time) string { return at.UTC().Format(waitDeadlineLayout) }

// The stored deadline as waitDeadlineLayout; the zero time for none.
const (
	waitDeadlineSQLite   = `loom_wait_deadline(coalesce(w.value->>'deadline', '0001-01-01T00:00:00Z'))`
	waitDeadlinePostgres = `(to_char(regexp_replace(coalesce(w.value->>'deadline', '0001-01-01T00:00:00Z'), '[.][0-9]+', '')::timestamptz AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS')
			|| '.' || rpad(coalesce(substring(w.value->>'deadline' from '[.]([0-9]+)'), ''), 9, '0')) COLLATE "C"`
)

// waitsSQL builds the wait list read.
func waitsSQL(service, aggregate string, q Query, sqlite bool) (string, []any, error) {
	if q.Namespace == "" && !q.AllNamespaces {
		return "", nil, fmt.Errorf("loom: query needs a namespace")
	}
	if len(q.Fields) > 0 {
		return "", nil, fmt.Errorf("loom: a wait query does not take Fields")
	}
	byDeadline, cmp, dir := false, ">", "ASC"
	switch q.OrderBy {
	case "", "updated_at":
	case "deadline":
		byDeadline = true
	case "-deadline":
		byDeadline, cmp, dir = true, "<", "DESC"
	default:
		return "", nil, fmt.Errorf("loom: bad order field %q: waits are ordered by deadline", q.OrderBy)
	}

	args := []any{service}
	bind := func(v any) string {
		args = append(args, v)
		return fmt.Sprintf("$%d", len(args))
	}
	deadline, each := waitDeadlinePostgres, `CROSS JOIN LATERAL jsonb_array_elements(CASE WHEN jsonb_typeof(l.waits) = 'array' THEN l.waits ELSE '[]' END) AS w(value)`
	if sqlite {
		deadline, each = waitDeadlineSQLite, `JOIN json_each(l.waits) w ON json_type(l.waits) = 'array'`
	}
	var b strings.Builder
	fmt.Fprintf(&b, `WITH held AS (
		SELECT l.aggregate_type, l.namespace, l.aggregate_id, coalesce(w.value->>'name', '') AS name,
		       coalesce(w.value->>'owner', '') AS owner, %s AS deadline
		FROM loom_loop_due l %s
		WHERE l.service=$1`, deadline, each)
	if aggregate != "" {
		b.WriteString(" AND l.aggregate_type=" + bind(aggregate))
	}
	if !q.AllNamespaces {
		b.WriteString(" AND l.namespace=" + bind(q.Namespace))
	}
	var after string
	if q.After != nil {
		w, err := parseWaitRowID(q.After.ID)
		if err != nil {
			return "", nil, err
		}
		instance := strings.Join([]string{bind(w.Aggregate), bind(w.Namespace), bind(w.ID)}, ", ")
		cols, vals := "aggregate_type, namespace, aggregate_id, name", instance+", "+bind(w.Name)
		if byDeadline {
			at, err := time.Parse(time.RFC3339Nano, q.After.Value)
			if err != nil {
				return "", nil, fmt.Errorf("loom: cursor: invalid deadline: %w", err)
			}
			cols, vals = "deadline, "+cols, bind(waitDeadlineKey(at))+", "+vals
		} else {
			// Start the primary key scan at the instance the last page ended
			// in, instead of unpacking the waits of every one before it.
			fmt.Fprintf(&b, " AND (l.aggregate_type, l.namespace, l.aggregate_id) >= (%s)", instance)
		}
		after = fmt.Sprintf(" AND (%s) %s (%s)", cols, cmp, vals)
	}
	b.WriteString(`)
		SELECT aggregate_type, namespace, aggregate_id, name, owner, deadline FROM held WHERE true`)
	for _, f := range q.Filters {
		op, ok := map[string]string{"eq": "=", "ne": "<>", "gt": ">", "gte": ">=", "lt": "<", "lte": "<="}[f.Op]
		if f.Field != "deadline" || !ok {
			return "", nil, fmt.Errorf("loom: a wait query cannot filter %q by %q", f.Field, f.Op)
		}
		at, err := time.Parse(time.RFC3339Nano, f.Value)
		if err != nil {
			return "", nil, fmt.Errorf("loom: filter: invalid deadline: %w", err)
		}
		// The zero time stands for no deadline, which has not passed.
		fmt.Fprintf(&b, " AND deadline <> %s AND deadline %s %s", bind(waitDeadlineKey(time.Time{})), op, bind(waitDeadlineKey(at)))
	}
	b.WriteString(after + " ORDER BY ")
	if byDeadline {
		b.WriteString("deadline " + dir + ", ")
	}
	fmt.Fprintf(&b, "aggregate_type %[1]s, namespace %[1]s, aggregate_id %[1]s, name %[1]s LIMIT %[2]d", dir, clampLimit(q.Limit))
	return b.String(), args, nil
}
