package loom

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// The entity query layer: filtered, ordered, paginated reads over read
// models (and records). Filters compile to parameterized jsonb SQL; field
// names are validated, values are always bound parameters.

type Filter struct {
	Field string
	Op    string // eq | ne | gt | gte | lt | lte | like
	Value string
}

type Query struct {
	Namespace string
	// AllNamespaces searches across every namespace (Namespace empty) —
	// the god-mode read; rows carry their namespace either way.
	AllNamespaces bool
	Filters       []Filter
	// Where narrows the read further: each predicate must hold (Condition).
	// The gateway puts what a caller may see here, apart from what it asks
	// for in Filters, and a filter on a document read is never evaluated on
	// a row Where leaves out. It takes conditions with the caller's values
	// in them (Grants.Resolve).
	Where []Where
	// OrderBy is a state field, or "updated_at"; prefix "-" for descending.
	OrderBy string
	Limit   int
	// After pages past a previous page's boundary row by keyset — the
	// cursor-pagination replacement for an offset, which skipped or
	// repeated rows whenever OrderBy's column tied across a page
	// boundary. ORDER BY always tie-breaks on id, so a Cursor built (via
	// Row.Cursor) from the last row of one page, fed in here, reads the
	// next page exactly once regardless of ties. Nil reads the first page.
	After *Cursor
	// Fields, when set, narrows each Row.Data to the named state fields —
	// the list read selects only those, so unasked columns are never read.
	// Nil or empty reads the whole row. The meta fields (id, namespace,
	// updated_at) ride every Row regardless and are ignored here. Filters
	// and OrderBy may name fields that Fields leaves out.
	Fields []string
	// OrderNotNull declares that OrderBy's column never holds NULL, so a
	// cursor-paged read of it uses a plain row-value comparison —
	// (col, id) < ($1, $2), no "IS NULL OR" — letting a matching
	// (filter columns…, col, id) index serve the whole predicate as an
	// Index Cond instead of a Filter. The default order (OrderBy empty,
	// or "updated_at") is always treated this way; OrderNotNull only
	// matters for a custom field. Setting it on a column that can be
	// NULL silently drops rows with a NULL value past the first page —
	// they neither sort nor compare the same way again.
	OrderNotNull bool
	// versioned selects each row's stream version after its document:
	// set for an aggregate mirror, the only rows that have one.
	versioned bool
	// ids, when set, keeps only the rows with these ids: @table reads only
	// (QueryAdded).
	ids []string
	// rows finds what Where's conditions are about; the client sets it.
	rows func(name string) (relation, error)
}

// Row is one query hit: the entity/record id plus its state document.
type Row struct {
	ID        string          `json:"id"`
	Namespace string          `json:"namespace"`
	UpdatedAt time.Time       `json:"updated_at"`
	Data      json.RawMessage `json:"data"`
	// Version is the stream version Data was folded to, on the rows of a
	// @table aggregate. Zero on entities and records, which have none, and
	// on a mirror row Migrate has not versioned.
	Version int `json:"version,omitempty"`
	// Hidden names the state fields left out of Data because the caller of
	// a declared read is not shown them (ReadRow). No query sets it.
	Hidden []string `json:"-"`
}

// Cursor marks a page boundary for keyset pagination: the OrderBy
// column's value (as text — bound the same untyped way a Filter's value
// is, so the column's own type drives the comparison), and the namespace
// and id tie-breakers, all of the boundary row. Build one with Row.Cursor.
type Cursor struct {
	Value string
	// Null marks that the OrderBy column's value was itself NULL on the
	// boundary row; Value is meaningless when Null is true.
	Null bool
	ID   string
	// Namespace is the boundary row's. A read of every namespace
	// (Query.AllNamespaces) orders by value, namespace and id, since one id
	// can be in more than one namespace. A cursor without it, as one made
	// before it was kept, goes by value and id alone.
	Namespace string
}

// Cursor builds the keyset-pagination boundary for paging past r on a
// list read ordered by orderBy — the same string passed as Query.OrderBy
// for that read ("" and "updated_at" both mean the updated_at column). A
// custom field's value is read from r.Data, so r must come from a read
// whose Fields was nil or named that field — one that narrowed it out
// leaves no value here to build the cursor from.
func (r Row) Cursor(orderBy string) (Cursor, error) {
	field := strings.TrimPrefix(orderBy, "-")
	if field == "" || field == "updated_at" {
		return Cursor{ID: r.ID, Namespace: r.Namespace, Value: r.UpdatedAt.UTC().Format(time.RFC3339Nano)}, nil
	}
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(r.Data, &doc); err != nil {
		return Cursor{}, fmt.Errorf("loom: cursor: %w", err)
	}
	raw, ok := doc[field]
	if !ok {
		return Cursor{}, fmt.Errorf("loom: cursor: field %q not in row (Fields narrowed it out?)", field)
	}
	if string(raw) == "null" {
		return Cursor{ID: r.ID, Namespace: r.Namespace, Null: true}, nil
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return Cursor{ID: r.ID, Namespace: r.Namespace, Value: s}, nil
	}
	return Cursor{ID: r.ID, Namespace: r.Namespace, Value: string(raw)}, nil
}

// keysetFilter appends the WHERE predicate that continues a list read
// past Cursor c on a column read as orderExpr (descending when desc),
// tie-broken by nsExpr and idExpr: a row matches exactly when it sorts
// strictly after c in that order — the same order the paired ORDER BY
// clause (keysetOrder) produces — so paging with this predicate between
// calls visits every row once even when orderExpr ties.
//
// nsExpr is the namespace column of a read that spans namespaces, and ""
// for one of a single namespace, where it is the same on every row. It is
// not used for a cursor that has no namespace.
//
// notNull declares orderExpr never holds NULL (the caller's default
// order, or a custom field with Query.OrderNotNull set): the predicate
// is then the plain row-value comparison (orderExpr, nsExpr, idExpr) <op>
// (value, namespace, id), which a matching multicolumn index can serve as
// an Index Cond. Otherwise the predicate is the NULLS-last-safe OR form,
// with NULLS always last.
func keysetFilter(b *strings.Builder, args *[]any, orderExpr, nsExpr, idExpr string, desc, notNull bool, c Cursor) {
	keysetFilterValue(b, args, orderExpr, nsExpr, idExpr, desc, notNull, c, c.Value)
}

// keysetFilterValue lets a store bind a typed cursor without changing the
// public string cursor or the predicate/index shape used by PostgreSQL.
func keysetFilterValue(b *strings.Builder, args *[]any, orderExpr, nsExpr, idExpr string, desc, notNull bool, c Cursor, value any) {
	cmp := ">"
	if desc {
		cmp = "<"
	}
	// tie is what breaks a tie of orderExpr, and its arguments.
	tie, tieArgs := idExpr, []any{c.ID}
	if nsExpr != "" && c.Namespace != "" {
		tie, tieArgs = nsExpr+", "+idExpr, []any{c.Namespace, c.ID}
	}
	bind := func(vals ...any) string {
		marks := make([]string, len(vals))
		for i, v := range vals {
			*args = append(*args, v)
			marks[i] = fmt.Sprintf("$%d", len(*args))
		}
		return strings.Join(marks, ", ")
	}
	if notNull {
		fmt.Fprintf(b, " AND (%s, %s) %s (%s)", orderExpr, tie, cmp, bind(append([]any{value}, tieArgs...)...))
		return
	}
	tieCmp := fmt.Sprintf("(%s) %s (%s)", tie, cmp, bind(tieArgs...))
	if c.Null {
		fmt.Fprintf(b, " AND %s IS NULL AND %s", orderExpr, tieCmp)
		return
	}
	valArg := bind(value)
	fmt.Fprintf(b, " AND (%s IS NULL OR %s %s %s OR (%s = %s AND %s))",
		orderExpr, orderExpr, cmp, valArg, orderExpr, valArg, tieCmp)
}

// keysetOrder is the ORDER BY of a keyset-paged read, and nsExpr is as
// keysetFilter has it: value, then namespace, then id.
func keysetOrder(orderExpr, dir, nsExpr, idDir string) string {
	if nsExpr != "" {
		return fmt.Sprintf("ORDER BY %s %s, %s %s, id %s", orderExpr, dir, nsExpr, idDir, idDir)
	}
	return fmt.Sprintf("ORDER BY %s %s, id %s", orderExpr, dir, idDir)
}

// keysetNamespace is the namespace column a keyset-paged read of q goes by,
// or "" when q reads one namespace.
func keysetNamespace(q Query) string {
	if q.AllNamespaces {
		return "namespace"
	}
	return ""
}

var fieldRe = regexp.MustCompile(`^[a-z_][a-z0-9_]*$`)

// QueryEntities searches a read model: a projection's entity, or a @table
// aggregate's state mirror (registered under the aggregate's name).
func (c *Client) QueryEntities(ctx context.Context, entity string, q Query) ([]Row, error) {
	return c.queryEntities(ctx, c.db, entity, q)
}

// queryEntities is QueryEntities on db: the pool, or a unit of work's
// transaction.
func (c *Client) queryEntities(ctx context.Context, db querier, entity string, q Query) ([]Row, error) {
	if table := c.tables[entity]; table != nil {
		return c.queryTable(ctx, db, table, q)
	}
	found := false
	for _, p := range c.reg.Projections {
		if p.Entity == entity {
			found = true
		}
	}
	if !found {
		return nil, fmt.Errorf("loom: unknown entity %s", entity)
	}
	return c.queryDocs(ctx, db, "loom_entities", "entity_type", entity, q)
}

// QueryRecords searches state-of-record objects.
func (c *Client) QueryRecords(ctx context.Context, record string, q Query) ([]Row, error) {
	return c.queryRecords(ctx, c.db, record, q)
}

// queryRecords is QueryRecords on db: the pool, or a unit of work's
// transaction.
func (c *Client) queryRecords(ctx context.Context, db querier, record string, q Query) ([]Row, error) {
	found := false
	for _, r := range c.reg.Records {
		if r.Name == record {
			found = true
		}
	}
	if !found {
		return nil, fmt.Errorf("loom: unknown record %s", record)
	}
	return c.queryDocs(ctx, db, "loom_records", "record_type", record, q)
}

func (c *Client) queryDocs(ctx context.Context, db querier, table, typeCol, typeName string, q Query) ([]Row, error) {
	q.rows = c.rows
	query, args, err := docsListSQLForStore(table, typeCol, typeName, c.reg.Service, q, c.pool == nil)
	if err != nil {
		return nil, err
	}
	return c.scanRows(ctx, db, query, args)
}

// docsListSQL builds the jsonb-document list read. Pure, so the SQL shape
// is unit-testable without Postgres.
func docsListSQL(table, typeCol, typeName, service string, q Query) (string, []any, error) {
	return docsListSQLForStore(table, typeCol, typeName, service, q, false)
}

// docsListSQLForStore keeps dialect-specific expressions in the builder,
// rather than rewriting SQL literals or PostgreSQL JSON concatenation.
func docsListSQLForStore(table, typeCol, typeName, service string, q Query, sqlite bool) (string, []any, error) {
	if q.Namespace == "" && !q.AllNamespaces {
		return "", nil, fmt.Errorf("loom: query needs a namespace")
	}
	q.Limit = clampLimit(q.Limit)

	doc := "data"
	if len(q.Fields) > 0 {
		var err error
		doc, err = documentSelectionSQL(q.Fields, sqlite)
		if err != nil {
			return "", nil, err
		}
	}

	// Materialize the bounded page before constructing selected JSON. Without
	// this fence SQLite can evaluate a wide JSON expression for every row
	// visited by the top-N sort, even when the caller asks for one small page.
	selectDoc := doc
	if sqlite && len(q.Fields) > 0 {
		selectDoc = "data"
	}
	var b strings.Builder
	var args []any
	if q.AllNamespaces {
		args = []any{service, typeName}
		fmt.Fprintf(&b, `SELECT id, namespace, updated_at, %s FROM %s WHERE service=$1 AND %s=$2`, selectDoc, table, typeCol)
	} else {
		args = []any{service, q.Namespace, typeName}
		fmt.Fprintf(&b, `SELECT id, namespace, updated_at, %s FROM %s WHERE service=$1 AND namespace=$2 AND %s=$3`, selectDoc, table, typeCol)
	}

	if err := docsFilterSQL(&b, &args, table, typeName, service, q, sqlite); err != nil {
		return "", nil, err
	}

	orderCol, desc, notNull := "updated_at", true, true
	if q.OrderBy != "" {
		field := strings.TrimPrefix(q.OrderBy, "-")
		desc = strings.HasPrefix(q.OrderBy, "-")
		if field == "updated_at" {
			orderCol = "updated_at"
		} else {
			if !fieldRe.MatchString(field) {
				return "", nil, fmt.Errorf("loom: bad order field %q", field)
			}
			orderCol = fmt.Sprintf("data->>'%s'", field)
			if sqlite {
				orderCol = sqliteDocText(field)
			}
			notNull = q.OrderNotNull
		}
	}

	if q.After != nil {
		var value any = q.After.Value
		if sqlite && orderCol == "updated_at" {
			if q.After.Null {
				return "", nil, fmt.Errorf("loom: cursor: updated_at cannot be null")
			}
			at, err := time.Parse(time.RFC3339Nano, q.After.Value)
			if err != nil {
				return "", nil, fmt.Errorf("loom: cursor: invalid updated_at: %w", err)
			}
			// openSQLite binds time.Time as integer Unix microseconds,
			// exactly like the stored timestamp, not RFC3339 TEXT.
			value = at
		}
		keysetFilterValue(&b, &args, orderCol, keysetNamespace(q), "id", desc, notNull, *q.After, value)
	}

	dir, idDir := "ASC", "ASC"
	if sqlite && !notNull {
		// SQLite defaults ASC to NULLS FIRST; PostgreSQL uses LAST.
		dir = "ASC NULLS LAST"
	}
	if desc {
		dir, idDir = "DESC", "DESC"
		if !notNull {
			// Postgres defaults DESC to NULLS FIRST, so every row missing
			// the order field would pin to the top of a newest-first list
			// (e.g. a backfilled invoice with no requested_at leading the
			// admin list forever). Rows without the field sort last in
			// both directions.
			dir = "DESC NULLS LAST"
		}
	}
	order := keysetOrder(orderCol, dir, keysetNamespace(q), idDir)
	fmt.Fprintf(&b, " %s LIMIT %d", order, q.Limit)
	if sqlite && len(q.Fields) > 0 {
		// Repeat ORDER BY outside the CTE: materialization does not promise
		// row order. Filters/order fields need not be among selected fields.
		return fmt.Sprintf("WITH loom_page AS MATERIALIZED (%s) SELECT id, namespace, updated_at, %s FROM loom_page %s", b.String(), doc, order), args, nil
	}
	return b.String(), args, nil
}

// docsFilterSQL appends a document read's Filters and Where. A filter casts
// the field it compares, and a cast that fails names the value: with a
// Where, no filter is evaluated on a row it leaves out.
func docsFilterSQL(b *strings.Builder, args *[]any, table, typeName, service string, q Query, sqlite bool) error {
	where, err := q.narrowed(args, typeName, table, service, sqlite)
	if err != nil {
		return err
	}
	open := " AND "
	switch {
	case where == "":
	case len(q.Filters) == 0:
		b.WriteString(" AND " + where)
	default:
		open = " AND CASE WHEN " + where + " THEN "
	}
	for _, f := range q.Filters {
		frag, arg, err := filterSQL(f)
		if err != nil {
			return err
		}
		*args = append(*args, arg)
		if sqlite && f.Op == "like" {
			// SQLite LIKE only folds ASCII by itself. Fold Unicode text
			// explicitly and retain PostgreSQL's backslash escape rule.
			fmt.Fprintf(b, `%s(loom_lower(%s) LIKE loom_lower($%d) ESCAPE '\')`, open, sqliteDocText(f.Field), len(*args))
		} else {
			fmt.Fprintf(b, "%s%s$%d)", open, frag, len(*args))
		}
		open = " AND "
	}
	if where != "" && len(q.Filters) > 0 {
		b.WriteString(" ELSE false END")
	}
	return nil
}

func clampLimit(n int) int {
	if n <= 0 {
		return 100
	}
	if n > MaxPage {
		return MaxPage
	}
	return n
}

// metaField reports a Row meta column, which every list read returns
// outside Data; naming one in Query.Fields is a no-op.
func metaField(f string) bool {
	return f == "id" || f == "namespace" || f == "updated_at"
}

// documentSelectionSQL writes directly into one buffer rather than building
// and then joining a slice of temporary strings for every selected column.
// Postgres joins successive 50-pair objects; SQLite nests json_set calls
// around the preceding result to preserve JSON nulls and nested values.
func documentSelectionSQL(fields []string, sqlite bool) (string, error) {
	const chunk = 50
	count, size := 0, 0
	for _, f := range fields {
		if metaField(f) {
			continue
		}
		if !fieldRe.MatchString(f) {
			return "", fmt.Errorf("loom: bad field %q", f)
		}
		count++
		size += 2*len(f) + 18
	}
	if count == 0 {
		if sqlite {
			return "'{}'", nil
		}
		return "'{}'::jsonb", nil
	}
	chunks := (count + chunk - 1) / chunk
	var b strings.Builder
	b.Grow(size + chunks*24)
	if sqlite {
		for range chunks {
			b.WriteString("json_set(")
		}
		b.WriteString("'{}'")
	}
	i := 0
	for _, f := range fields {
		if metaField(f) {
			continue
		}
		if sqlite {
			b.WriteString(", '$.")
		} else {
			if i%chunk == 0 {
				if i != 0 {
					b.WriteString(" || ")
				}
				b.WriteString("jsonb_build_object(")
			} else {
				b.WriteString(", ")
			}
			b.WriteByte('\'')
		}
		b.WriteString(f)
		b.WriteString("', data->'")
		b.WriteString(f)
		b.WriteByte('\'')
		i++
		if i%chunk == 0 || i == count {
			b.WriteByte(')')
		}
	}
	return b.String(), nil
}

// idsSQL appends the predicate that keeps only the rows with these ids.
func idsSQL(b *strings.Builder, args *[]any, ids []string) {
	for i, id := range ids {
		*args = append(*args, id)
		if i == 0 {
			b.WriteString(" AND id IN (")
		} else {
			b.WriteString(", ")
		}
		fmt.Fprintf(b, "$%d", len(*args))
	}
	if len(ids) > 0 {
		b.WriteByte(')')
	}
}

// buildObjectSQL renders jsonb_build_object over "'key', value" pairs,
// chunked and joined with || because a Postgres function takes at most 100
// arguments (50 pairs).
func buildObjectSQL(pairs []string) string {
	if len(pairs) == 0 {
		return "'{}'::jsonb"
	}
	var parts []string
	for len(pairs) > 0 {
		n := min(len(pairs), 50)
		parts = append(parts, "jsonb_build_object("+strings.Join(pairs[:n], ", ")+")")
		pairs = pairs[n:]
	}
	return strings.Join(parts, " || ")
}

// scanRows runs a list read and scans its (id, namespace, updated_at, doc)
// rows.
func (c *Client) scanRows(ctx context.Context, db querier, query string, args []any) ([]Row, error) {
	return c.scanRowList(ctx, db, query, args, false)
}

// scanRowList is scanRows, with the version column of a versioned query.
func (c *Client) scanRowList(ctx context.Context, db querier, query string, args []any, versioned bool) ([]Row, error) {
	rows, err := db.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []Row
	for rows.Next() {
		var r Row
		var version *int // null until Migrate has stamped the row
		// database/sql converts both SQLite TEXT expressions and stored
		// BLOB JSON to []byte, but not to the named json.RawMessage type.
		var data []byte
		dest := []any{&r.ID, &r.Namespace, &r.UpdatedAt, &data}
		if versioned {
			dest = append(dest, &version)
		}
		if err := rows.Scan(dest...); err != nil {
			return nil, err
		}
		r.Data = data
		if version != nil {
			r.Version = *version
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// filterSQL compiles one filter to a fragment ending just before the bound
// parameter. Numeric and boolean literals compare typed; everything else
// compares as text.
func filterSQL(f Filter) (frag string, arg any, err error) {
	if !fieldRe.MatchString(f.Field) {
		return "", nil, fmt.Errorf("loom: bad filter field %q", f.Field)
	}
	if f.Op == "like" {
		return fmt.Sprintf("((data->>'%s') ILIKE ", f.Field), "%" + f.Value + "%", nil
	}
	op, ok := map[string]string{
		"": "=", "eq": "=", "ne": "<>", "gt": ">", "gte": ">=", "lt": "<", "lte": "<=",
	}[f.Op]
	if !ok {
		return "", nil, fmt.Errorf("loom: bad filter op %q", f.Op)
	}
	if n, nerr := strconv.ParseFloat(f.Value, 64); nerr == nil {
		return fmt.Sprintf("((data->>'%s')::numeric %s ", f.Field, op), n, nil
	}
	if f.Value == "true" || f.Value == "false" {
		return fmt.Sprintf("((data->>'%s')::boolean %s ", f.Field, op), f.Value == "true", nil
	}
	return fmt.Sprintf("((data->>'%s') %s ", f.Field, op), f.Value, nil
}

// LogQuery filters the service's slice of the event log.
type LogQuery struct {
	Namespace     string
	Type          string
	Types         []string // any of these, and Type if it is set too; empty is no filter
	AggregateType string
	AggregateID   string
	CorrelationID string
	AfterSeq      int64 // exclusive lower bound on GlobalSeq; 0 is none
	BeforeSeq     int64 // exclusive upper bound on GlobalSeq; 0 is none
	Since         time.Time
	Until         time.Time
	Limit         int
	Ascending     bool
}

// LogEntry is one event row with its payload left raw (foreign or legacy
// types stay browsable even without a local registration).
type LogEntry struct {
	GlobalSeq     int64           `json:"global_seq"`
	Namespace     string          `json:"namespace"`
	AggregateType string          `json:"aggregate_type"`
	AggregateID   string          `json:"aggregate_id"`
	Version       int             `json:"version"`
	Type          string          `json:"type"`
	SchemaVersion int             `json:"schema_version"`
	At            time.Time       `json:"at"`
	CorrelationID string          `json:"correlation_id,omitempty"`
	CausationID   string          `json:"causation_id,omitempty"`
	Actor         string          `json:"actor,omitempty"`
	Data          json.RawMessage `json:"data"`
}

// QueryLog browses the event log. Time-range scans ride the BRIN index —
// the log is the timeseries. To page newest first, set BeforeSeq to the last
// GlobalSeq of each page: events of one timestamp are neither lost nor repeated.
// To page oldest first, set Ascending and do the same with AfterSeq. The limit
// counts only events that match the filters, so one cursor pages several Types.
func (c *Client) QueryLog(ctx context.Context, q LogQuery) ([]LogEntry, error) {
	return c.queryLog(ctx, q, true)
}

func (c *Client) queryLog(ctx context.Context, q LogQuery, presize bool) ([]LogEntry, error) {
	if q.Limit <= 0 {
		q.Limit = 100
	}
	if q.Limit > 1000 {
		q.Limit = 1000
	}
	var b strings.Builder
	args := []any{c.reg.Service}
	b.WriteString(`SELECT global_seq, namespace, aggregate_type, aggregate_id, version, type, schema_version, at, correlation_id, causation_id, actor, ` + eventPayloadSQL + `
		FROM loom_events WHERE service=$1`)
	and := func(frag string, v any) {
		args = append(args, v)
		fmt.Fprintf(&b, " AND %s$%d", frag, len(args))
	}
	if q.Namespace != "" {
		and("namespace=", q.Namespace)
	}
	if len(q.Types) > 0 {
		types := q.Types
		if q.Type != "" {
			types = append([]string{q.Type}, types...)
		}
		in, arg := c.typeIn("type", len(args)+1, types)
		args = append(args, arg)
		b.WriteString(" AND " + in)
	} else if q.Type != "" {
		and("type=", q.Type)
	}
	if q.AggregateType != "" {
		and("aggregate_type=", q.AggregateType)
	}
	if q.AggregateID != "" {
		and("aggregate_id=", q.AggregateID)
	}
	if q.CorrelationID != "" {
		and("correlation_id=", q.CorrelationID)
	}
	if q.AfterSeq > 0 {
		and("global_seq>", q.AfterSeq)
	}
	if q.BeforeSeq != 0 {
		and("global_seq<", q.BeforeSeq)
	}
	if !q.Since.IsZero() {
		and("at>=", q.Since)
	}
	if !q.Until.IsZero() {
		and("at<", q.Until)
	}
	dir := "DESC"
	if q.Ascending {
		dir = "ASC"
	}
	fmt.Fprintf(&b, " ORDER BY global_seq %s LIMIT %d", dir, q.Limit)

	rows, err := c.db.Query(ctx, b.String(), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []LogEntry
	for rows.Next() {
		var e LogEntry
		var hot, packed []byte
		if err := rows.Scan(&e.GlobalSeq, &e.Namespace, &e.AggregateType, &e.AggregateID, &e.Version, &e.Type, &e.SchemaVersion, &e.At, &e.CorrelationID, &e.CausationID, &e.Actor, &hot, &packed); err != nil {
			return nil, err
		}
		e.Data, err = c.payload(ctx, e.GlobalSeq, hot, packed)
		if err != nil {
			return nil, err
		}
		// Let short reads grow on demand. Once a page fills a small buffer,
		// grow in larger steps, without reserving beyond the SQL limit.
		if presize && len(out) == cap(out) && (q.Limit <= 8 || len(out) >= 8) {
			buf := make([]LogEntry, len(out), min(q.Limit, max(8, 4*len(out))))
			copy(buf, out)
			out = buf
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// LogStats counts events by type since a time — the rate/volume view.
func (c *Client) LogStats(ctx context.Context, since time.Time) (map[string]int64, error) {
	if since.IsZero() {
		since = time.Now().Add(-24 * time.Hour)
	}
	rows, err := c.db.Query(ctx, `
		SELECT type, count(*) FROM loom_events
		WHERE service=$1 AND at >= $2
		GROUP BY type`,
		c.reg.Service, since)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]int64{}
	for rows.Next() {
		var t string
		var n int64
		if err := rows.Scan(&t, &n); err != nil {
			return nil, err
		}
		out[t] = n
	}
	return out, rows.Err()
}
