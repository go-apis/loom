package loom

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
)

// SQLite @table support. A TableDef's DDL and SQL are written in Postgres'
// dialect (the default generator target), so on SQLite the table, its
// document read and its batch read are built here from TableDef.Columns
// instead: the runtime never depends on which target generated the code.
//
// Storage per declared column type: bigint, double precision and text
// are native; boolean is 0/1; uuid is canonical text; timestamptz is the
// same integer Unix microseconds every other SQLite timestamp in loom is
// (openSQLite); jsonb is JSON text. Documents are rebuilt with json_object
// in the same shape Postgres' to_jsonb(t) gives, so Entity, QueryEntities
// and batch folds share the doc-store unmarshal path.

// sqliteColumnTypes maps a TableColumn.Type to the declared SQLite type.
// Each keeps a distinct name (so drift between, say, uuid and text is
// still visible in pragma_table_info) with the affinity its values need.
var sqliteColumnTypes = map[string]string{
	"bigint":           "bigint",           // INTEGER
	"double precision": "double precision", // REAL
	"boolean":          "boolean",          // NUMERIC, holds 0/1
	"text":             "text",
	"uuid":             "uuid text",   // TEXT
	"timestamptz":      "timestamptz", // NUMERIC, holds Unix µs
	"jsonb":            "jsonb text",  // TEXT
}

func sqliteColumnType(pgType string) string {
	if t, ok := sqliteColumnTypes[pgType]; ok {
		return t
	}
	return pgType
}

// sqliteTableDDL is TableDef.DDL for SQLite, built from the columns.
func sqliteTableDDL(def *TableDef) string {
	var b strings.Builder
	fmt.Fprintf(&b, "CREATE TABLE IF NOT EXISTS %s (\n\tservice text NOT NULL,\n\tnamespace text NOT NULL,\n\tid text NOT NULL,\n", quoteIdent(def.Name))
	for _, col := range def.Columns {
		fmt.Fprintf(&b, "\t%s %s,\n", quoteIdent(col.Name), sqliteColumnType(col.Type))
	}
	b.WriteString("\tupdated_at timestamp NOT NULL DEFAULT (now()),\n\tPRIMARY KEY (service, namespace, id)\n)")
	return b.String()
}

// sqliteColumnJSON is the expression for one column's value as a member
// of the document, with an optional table alias prefix.
func sqliteColumnJSON(col TableColumn, prefix string) string {
	c := prefix + quoteIdent(col.Name)
	switch col.Type {
	case "boolean":
		// -> keeps the JSON subtype, so json_object writes true/false
		return fmt.Sprintf("('[false,true]' -> %s)", c)
	case "jsonb":
		return fmt.Sprintf("json(%s)", c)
	case "timestamptz":
		// RFC 3339 with microseconds, floored correctly before 1970
		frac := fmt.Sprintf("((%s %% 1000000) + 1000000) %% 1000000", c)
		return fmt.Sprintf(
			"CASE WHEN %[1]s IS NULL THEN NULL ELSE strftime('%%Y-%%m-%%dT%%H:%%M:%%S', (%[1]s - %[2]s) / 1000000, 'unixepoch') || '.' || printf('%%06d', %[2]s) || 'Z' END",
			c, frac)
	default:
		return c
	}
}

// sqliteDocSQL builds a JSON object over cols. json_object takes a bounded
// argument list, so past the first 50 members json_set extends it (it
// keeps nulls and JSON-subtyped values, unlike json_patch).
func sqliteDocSQL(cols []TableColumn) string {
	return sqliteQualifiedDocSQL(cols, "")
}

func sqliteQualifiedDocSQL(cols []TableColumn, prefix string) string {
	if len(cols) == 0 {
		return "'{}'"
	}
	const chunk = 50
	var b strings.Builder
	n := min(len(cols), chunk)
	b.WriteString("json_object(")
	for i, col := range cols[:n] {
		if i > 0 {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "'%s', %s", col.Name, sqliteColumnJSON(col, prefix))
	}
	b.WriteString(")")
	doc := b.String()
	for rest := cols[n:]; len(rest) > 0; {
		n := min(len(rest), chunk)
		var s strings.Builder
		s.WriteString("json_set(" + doc)
		for _, col := range rest[:n] {
			fmt.Fprintf(&s, `, '$."%s"', %s`, col.Name, sqliteColumnJSON(col, prefix))
		}
		s.WriteString(")")
		doc, rest = s.String(), rest[n:]
	}
	return doc
}

// sqliteTableDoc is the full state document of a @table row on SQLite,
// over the table's unaliased columns: SELECT id, <doc> FROM <table> ...
func sqliteTableDoc(def *TableDef) string {
	return sqliteDocSQL(def.Columns)
}

func buildSQLiteTable(def *TableDef) *tableSQL {
	doc := sqliteTableDoc(def)
	return &tableSQL{
		def:       def,
		sqlite:    true,
		upsert:    tableUpsert(def), // INSERT ... ON CONFLICT DO UPDATE reads the same in SQLite
		selectDoc: fmt.Sprintf(`SELECT %s FROM %s WHERE service=$1 AND namespace=$2 AND id=$3`, doc, quoteIdent(def.Name)),
		// one JSON parameter of [namespace, id] pairs, as Postgres binds
		// two arrays; a subquery keeps json_each's own columns (id, key,
		// value, type...) from shadowing state columns of the same name
		selectBatch: fmt.Sprintf(`SELECT namespace, id, %s FROM %s
			WHERE service=$1 AND (namespace, id) IN (SELECT value->>0, value->>1 FROM json_each($2))`,
			doc, quoteIdent(def.Name)),
	}
}

// batchArgs binds selectBatch's keys for the table's store.
func (ts *tableSQL) batchArgs(service string, nss []string, ids []uuid.UUID) ([]any, error) {
	if !ts.sqlite {
		return []any{service, nss, ids}, nil
	}
	pairs := make([][2]string, len(nss))
	for i := range nss {
		pairs[i] = [2]string{nss[i], ids[i].String()}
	}
	raw, err := json.Marshal(pairs)
	if err != nil {
		return nil, err
	}
	return []any{service, string(raw)}, nil
}

// values is def.Values made bindable on the table's store. Postgres binds
// them unchanged. SQLite would store a json.RawMessage (a []byte) as a
// BLOB, which json() then reads as binary JSONB, so it binds as text.
func (ts *tableSQL) values(state EntityState) ([]any, error) {
	vals := ts.def.Values(state)
	if !ts.sqlite {
		return vals, nil
	}
	out := make([]any, len(vals))
	for i, v := range vals {
		switch v := v.(type) {
		case error: // JSONValue's marshal failure: fail loudly
			return nil, fmt.Errorf("loom: %s.%s: %w", ts.def.Name, ts.def.Columns[i].Name, v)
		case json.RawMessage:
			if v == nil {
				out[i] = nil
			} else {
				out[i] = string(v)
			}
		default:
			out[i] = v
		}
	}
	return out, nil
}

// upsertArgs is the single-row upsert's arguments.
func (ts *tableSQL) upsertArgs(service, namespace string, id uuid.UUID, state EntityState) ([]any, error) {
	vals, err := ts.values(state)
	if err != nil {
		return nil, err
	}
	return append([]any{service, namespace, id}, vals...), nil
}

var reIndexNulls = regexp.MustCompile(`(?i)\s+NULLS\s+(FIRST|LAST)\b`)

// migrateSQLiteTables is migrateTables on SQLite: create, the same
// additive-only column diff, then the fills still owed.
func (c *Client) migrateSQLiteTables(ctx context.Context) error {
	var drift []string
	for _, ts := range sortedTables(c.tables) {
		def := ts.def
		pre, err := c.liveColumns(ctx, def.Name)
		if err != nil {
			return err
		}
		if err := c.oweTableFill(ctx, ts, len(pre) > 0); err != nil {
			return err
		}
		if _, err := c.db.Exec(ctx, sqliteTableDDL(def)); err != nil {
			return fmt.Errorf("loom: create %s: %w", def.Name, err)
		}
		if err := c.migrateMirrorVersion(ctx, ts); err != nil {
			return err
		}
		live, err := c.liveColumns(ctx, def.Name)
		if err != nil {
			return err
		}
		for _, col := range def.Columns {
			liveType, ok := live[col.Name]
			if !ok {
				if _, err := c.db.Exec(ctx, fmt.Sprintf(`ALTER TABLE %s ADD COLUMN %s %s`,
					quoteIdent(def.Name), quoteIdent(col.Name), sqliteColumnType(col.Type))); err != nil {
					return fmt.Errorf("loom: add %s.%s: %w", def.Name, col.Name, err)
				}
				continue
			}
			// a table created from a SQLite-targeted tables_gen.sql
			// declares the Postgres type name: accept both spellings
			if liveType != sqliteColumnType(col.Type) && liveType != col.Type {
				drift = append(drift, fmt.Sprintf(
					"%s.%s is %s, schema wants %s", def.Name, col.Name, liveType, col.Type))
			}
		}
	}
	if len(drift) > 0 {
		return fmt.Errorf(
			"loom: incompatible table drift (the read model is rebuildable — drop the table, Migrate, then Rebuild the projection):\n  - %s",
			strings.Join(drift, "\n  - "))
	}
	if err := c.fillAggregateTables(ctx); err != nil {
		return err
	}
	return c.backfillMirrorVersions(ctx)
}

// migrateSQLiteIndexes creates each declared index. SQLite has no
// concurrent build (sqlitedialect.Translate drops CONCURRENTLY) and no invalid-index
// state to repair, and its CREATE INDEX rejects NULLS FIRST/LAST.
func (c *Client) migrateSQLiteIndexes(ctx context.Context) error {
	for _, ts := range sortedTables(c.tables) {
		for _, idx := range ts.def.Indexes {
			if _, err := c.db.Exec(ctx, reIndexNulls.ReplaceAllString(idx.DDL, "")); err != nil {
				return fmt.Errorf("loom: create index %s on %s: %w", idx.Name, ts.def.Name, err)
			}
		}
	}
	return nil
}

// sqliteTableArg converts a Filter or Cursor value (text) to the stored
// representation of a column of type typ, so the comparison is typed as
// on Postgres, where the column's type parses the untyped parameter.
func sqliteTableArg(field, typ, s string) (any, error) {
	bad := func(err error) error {
		return fmt.Errorf("loom: field %q: %q is not a valid %s: %w", field, s, typ, err)
	}
	switch typ {
	case "bigint":
		n, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
		if err != nil {
			return nil, bad(err)
		}
		return n, nil
	case "double precision":
		f, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
		if err != nil {
			return nil, bad(err)
		}
		return f, nil
	case "boolean":
		v, err := strconv.ParseBool(strings.TrimSpace(s))
		if err != nil {
			return nil, bad(err)
		}
		if v {
			return int64(1), nil
		}
		return int64(0), nil
	case "uuid":
		id, err := uuid.Parse(strings.TrimSpace(s))
		if err != nil {
			return nil, bad(err)
		}
		return id.String(), nil
	case "timestamptz":
		for _, layout := range []string{time.RFC3339Nano, "2006-01-02 15:04:05.999999999Z07:00", "2006-01-02"} {
			if t, err := time.Parse(layout, strings.TrimSpace(s)); err == nil {
				return t, nil // openSQLite binds time.Time as Unix µs
			}
		}
		return nil, bad(fmt.Errorf("want RFC 3339"))
	default:
		return s, nil
	}
}

// sqliteTableListSQL is tableListSQL on SQLite: typed column filters and
// ordering, keyset pages with the same NULLS LAST rule, and the document
// built only for the page's rows.
func sqliteTableListSQL(def *TableDef, service string, q Query) (string, []any, error) {
	if q.Namespace == "" && !q.AllNamespaces {
		return "", nil, fmt.Errorf("loom: query needs a namespace")
	}
	q.Limit = clampLimit(q.Limit)
	colType := map[string]string{}
	byName := map[string]TableColumn{}
	for _, col := range def.Columns {
		colType[col.Name] = col.Type
		byName[col.Name] = col
	}

	doc := sqliteTableDoc(def)
	if len(q.Fields) > 0 {
		var cols []TableColumn
		for _, f := range q.Fields {
			if metaField(f) {
				continue
			}
			col, ok := byName[f]
			if !ok {
				return "", nil, fmt.Errorf("loom: bad field %q", f)
			}
			cols = append(cols, col)
		}
		doc = sqliteDocSQL(cols)
	}
	if q.versioned {
		doc += ", " + mirrorVersionColumn
	}

	var b strings.Builder
	var args []any
	if q.AllNamespaces {
		args = []any{service}
		fmt.Fprintf(&b, `SELECT * FROM %s WHERE service=$1`, quoteIdent(def.Name))
	} else {
		args = []any{service, q.Namespace}
		fmt.Fprintf(&b, `SELECT * FROM %s WHERE service=$1 AND namespace=$2`, quoteIdent(def.Name))
	}

	idsSQL(&b, &args, q.ids)
	if where, err := q.narrowed(&args, def.Entity, quoteIdent(def.Name), service, true); err != nil {
		return "", nil, err
	} else if where != "" {
		b.WriteString(" AND " + where)
	}
	if err := sqliteTableFiltersSQL(&b, &args, colType, q.Filters); err != nil {
		return "", nil, err
	}

	orderCol, orderType, desc, notNull := "updated_at", "timestamptz", true, true
	if q.OrderBy != "" {
		field := strings.TrimPrefix(q.OrderBy, "-")
		desc = strings.HasPrefix(q.OrderBy, "-")
		if field != "updated_at" {
			typ, ok := colType[field]
			if !ok {
				return "", nil, fmt.Errorf("loom: bad order field %q", field)
			}
			orderCol, orderType = quoteIdent(field), typ
			notNull = q.OrderNotNull
		}
	}

	if q.After != nil {
		var value any
		if !q.After.Null {
			if orderType == "jsonb" {
				return "", nil, fmt.Errorf("loom: cursor: %s is not a scalar column", orderCol)
			}
			v, err := sqliteTableArg(strings.Trim(orderCol, `"`), orderType, q.After.Value)
			if err != nil {
				return "", nil, fmt.Errorf("loom: cursor: %w", err)
			}
			value = v
		} else if notNull {
			return "", nil, fmt.Errorf("loom: cursor: %s cannot be null", orderCol)
		}
		keysetFilterValue(&b, &args, orderCol, "id", desc, notNull, *q.After, value)
	}

	dir, idDir := "ASC", "ASC"
	if !notNull {
		dir = "ASC NULLS LAST" // SQLite defaults ASC to NULLS FIRST
	}
	if desc {
		dir, idDir = "DESC", "DESC"
		if !notNull {
			dir = "DESC NULLS LAST"
		}
	}
	order := fmt.Sprintf("ORDER BY %s %s, id %s", orderCol, dir, idDir)
	fmt.Fprintf(&b, " %s LIMIT %d", order, q.Limit)
	// materialize the bounded page first, so the document is built for
	// its rows only, not for every row the top-N sort visits
	return fmt.Sprintf("WITH loom_page AS MATERIALIZED (%s) SELECT id, namespace, updated_at, %s FROM loom_page %s",
		b.String(), doc, order), args, nil
}

// sqliteTableFiltersSQL is tableFiltersSQL on SQLite.
func sqliteTableFiltersSQL(b *strings.Builder, args *[]any, colType map[string]string, filters []Filter) error {
	for _, f := range filters {
		typ, ok := colType[f.Field]
		if !ok {
			return fmt.Errorf("loom: bad filter field %q", f.Field)
		}
		if typ == "jsonb" {
			return fmt.Errorf("loom: field %q is not a scalar column and cannot be filtered", f.Field)
		}
		if f.Op == "like" {
			if typ != "text" {
				return fmt.Errorf("loom: like filter needs a string field, %q is %s", f.Field, typ)
			}
			// SQLite LIKE folds only ASCII: fold Unicode as the doc store does
			*args = append(*args, "%"+f.Value+"%")
			fmt.Fprintf(b, ` AND loom_lower(%s) LIKE loom_lower($%d) ESCAPE '\'`, quoteIdent(f.Field), len(*args))
			continue
		}
		op, ok := map[string]string{
			"": "=", "eq": "=", "ne": "<>", "gt": ">", "gte": ">=", "lt": "<", "lte": "<=",
		}[f.Op]
		if !ok {
			return fmt.Errorf("loom: bad filter op %q", f.Op)
		}
		v, err := sqliteTableArg(f.Field, typ, f.Value)
		if err != nil {
			return err
		}
		*args = append(*args, v)
		fmt.Fprintf(b, " AND %s %s $%d", quoteIdent(f.Field), op, len(*args))
	}
	return nil
}
