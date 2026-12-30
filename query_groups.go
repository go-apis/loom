package loom

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/google/uuid"
)

// groupChunk bounds the values bound into one QueryEntityGroups statement:
// well under SQLite's and PostgreSQL's bind-parameter limits, together with
// the query's own filter parameters.
const groupChunk = 500

// QueryEntityGroups is QueryEntities run once per value, batched: for each
// distinct value v it returns the rows QueryEntities(ctx, entity, q') would,
// where q' is q plus the filter {Field: via, Value: v}. q's Namespace,
// Filters, OrderBy, OrderNotNull, Fields and Limit (now per value, same
// default and cap) keep their QueryEntities meaning; After is not supported
// since a cursor belongs to one list. Every distinct value is a key in the
// result, with a nil slice when nothing matched.
//
// Values are read with one statement per chunk of up to 500, limited per
// value with row_number() over a partition on the via field. Values whose
// filter would not compare as text — numeric or boolean literals on a
// document entity, or a typed-table column other than text or uuid — are
// read with their own QueryEntities call, preserving that filter's typed
// comparison. Rows are returned as QueryEntities returns them: @pii fields
// stay sealed exactly as they do in a list read.
func (c *Client) QueryEntityGroups(ctx context.Context, entity, via string, values []string, q Query) (map[string][]Row, error) {
	if q.After != nil {
		return nil, fmt.Errorf("loom: QueryEntityGroups does not page with After")
	}
	if !fieldRe.MatchString(via) {
		return nil, fmt.Errorf("loom: bad filter field %q", via)
	}
	table := c.tables[entity]
	if table == nil {
		found := false
		for _, p := range c.reg.Projections {
			if p.Entity == entity {
				found = true
			}
		}
		if !found {
			return nil, fmt.Errorf("loom: unknown entity %s", entity)
		}
	}
	sqlite := c.pool == nil

	out := make(map[string][]Row, len(values))
	var batch []string
	// canon maps the via value as the database renders it back to text
	// onto the requested value (a uuid column renders canonical lowercase).
	canon := map[string]string{}
	alias := map[string]string{} // another spelling → first requested value
	viaType := ""
	if table != nil {
		for _, col := range table.def.Columns {
			if col.Name == via {
				viaType = col.Type
			}
		}
		if viaType == "" {
			return nil, fmt.Errorf("loom: bad filter field %q", via)
		}
	}
	for _, v := range values {
		if _, dup := out[v]; dup {
			continue
		}
		out[v] = nil
		key, ok := groupBatchable(table != nil, viaType, v)
		if !ok {
			fq := q
			fq.Filters = append(append([]Filter(nil), q.Filters...), Filter{Field: via, Value: v})
			rows, err := c.QueryEntities(ctx, entity, fq)
			if err != nil {
				return nil, err
			}
			out[v] = rows
			continue
		}
		if prev, seen := canon[key]; seen {
			alias[v] = prev // two spellings of one uuid share rows
			continue
		}
		canon[key] = v
		batch = append(batch, v)
	}

	for len(batch) > 0 {
		n := min(len(batch), groupChunk)
		chunk := batch[:n]
		batch = batch[n:]
		var query string
		var args []any
		var err error
		q.versioned = table != nil && table.agg != nil
		if table != nil {
			query, args, err = tableGroupsSQL(table.def, c.reg.Service, via, chunk, q, sqlite)
		} else {
			query, args, err = docsGroupsSQL("loom_entities", "entity_type", entity, c.reg.Service, via, chunk, q, sqlite)
		}
		if err != nil {
			return nil, err
		}
		if err := c.scanGroups(ctx, query, args, q.versioned, func(group string, r Row) error {
			v, ok := canon[group]
			if !ok {
				v, ok = canon[strings.ToLower(group)]
			}
			if !ok {
				return fmt.Errorf("loom: QueryEntityGroups: unexpected group %q", group)
			}
			if sqlite && table != nil && len(q.Fields) > 0 {
				data, err := narrowDoc(r.Data, q.Fields)
				if err != nil {
					return err
				}
				r.Data = data
			}
			out[v] = append(out[v], r)
			return nil
		}); err != nil {
			return nil, err
		}
	}
	for v, prev := range alias {
		out[v] = out[prev]
	}
	return out, nil
}

// groupBatchable reports whether value v's via filter compares as text
// (so an IN list over the text value is the same predicate), and the key
// the database's text rendering of that value maps back to.
func groupBatchable(typed bool, viaType, v string) (string, bool) {
	if !typed {
		if _, err := strconv.ParseFloat(v, 64); err == nil {
			return "", false
		}
		if v == "true" || v == "false" {
			return "", false
		}
		return v, true
	}
	switch viaType {
	case "text":
		return v, true
	case "uuid":
		id, err := uuid.Parse(v)
		if err != nil {
			return "", false // let QueryEntities report the same error
		}
		return id.String(), true
	}
	return "", false
}

// groupOrder is the ORDER BY of the equivalent QueryEntities read.
func groupOrder(q Query, field func(string) (string, error), sqlite bool) (string, error) {
	orderCol, desc, notNull := "updated_at", true, true
	if q.OrderBy != "" {
		f := strings.TrimPrefix(q.OrderBy, "-")
		desc = strings.HasPrefix(q.OrderBy, "-")
		if f != "updated_at" {
			col, err := field(f)
			if err != nil {
				return "", err
			}
			orderCol = col
			notNull = q.OrderNotNull
		}
	}
	dir, idDir := "ASC", "ASC"
	if sqlite && !notNull {
		dir = "ASC NULLS LAST"
	}
	if desc {
		dir, idDir = "DESC", "DESC"
		if !notNull {
			dir = "DESC NULLS LAST"
		}
	}
	return fmt.Sprintf("%s %s, id %s", orderCol, dir, idDir), nil
}

// groupWrap limits the partitioned inner read per group and orders the
// result by group, then by the per-group order.
func groupWrap(inner, doc string, limit int) string {
	return fmt.Sprintf(`SELECT loom_group, id, namespace, updated_at, %s FROM (%s) loom_g WHERE loom_rn <= %d ORDER BY loom_group, loom_rn`,
		doc, inner, limit)
}

func groupIn(b *strings.Builder, args *[]any, expr string, values []string) {
	fmt.Fprintf(b, " AND %s IN (", expr)
	for i, v := range values {
		*args = append(*args, v)
		if i > 0 {
			b.WriteString(", ")
		}
		fmt.Fprintf(b, "$%d", len(*args))
	}
	b.WriteString(")")
}

// docsGroupsSQL is docsListSQLForStore over many via values at once.
func docsGroupsSQL(table, typeCol, typeName, service, via string, values []string, q Query, sqlite bool) (string, []any, error) {
	if q.Namespace == "" && !q.AllNamespaces {
		return "", nil, fmt.Errorf("loom: query needs a namespace")
	}
	limit := clampLimit(q.Limit)
	doc := "data"
	if len(q.Fields) > 0 {
		var err error
		if doc, err = documentSelectionSQL(q.Fields, sqlite); err != nil {
			return "", nil, err
		}
	}
	text := func(f string) string { return fmt.Sprintf("data->>'%s'", f) }
	if sqlite {
		text = sqliteDocText
	}
	order, err := groupOrder(q, func(f string) (string, error) {
		if !fieldRe.MatchString(f) {
			return "", fmt.Errorf("loom: bad order field %q", f)
		}
		return text(f), nil
	}, sqlite)
	if err != nil {
		return "", nil, err
	}

	var b strings.Builder
	var args []any
	// the inner select keeps the raw data column; the outer one narrows it,
	// so the selection is built only for rows within each group's limit
	fmt.Fprintf(&b, `SELECT %s AS loom_group, id, namespace, updated_at, data, row_number() OVER (PARTITION BY %s ORDER BY %s) AS loom_rn FROM %s WHERE service=$1`,
		text(via), text(via), order, table)
	args = append(args, service)
	if !q.AllNamespaces {
		args = append(args, q.Namespace)
		fmt.Fprintf(&b, " AND namespace=$%d", len(args))
	}
	args = append(args, typeName)
	fmt.Fprintf(&b, " AND %s=$%d", typeCol, len(args))
	for _, f := range q.Filters {
		frag, arg, err := filterSQL(f)
		if err != nil {
			return "", nil, err
		}
		args = append(args, arg)
		if sqlite && f.Op == "like" {
			fmt.Fprintf(&b, ` AND (loom_lower(%s) LIKE loom_lower($%d) ESCAPE '\')`, sqliteDocText(f.Field), len(args))
		} else {
			fmt.Fprintf(&b, " AND %s$%d)", frag, len(args))
		}
	}
	// the single-list filter is (data->>'via') = $n on both stores
	groupIn(&b, &args, fmt.Sprintf("(data->>'%s')", via), values)
	return groupWrap(b.String(), doc, limit), args, nil
}

// tableGroupsSQL is tableListSQL over many via values at once. On SQLite
// the table is read unaliased and its document built by sqliteTableDoc;
// Fields are then narrowed after the read.
func tableGroupsSQL(def *TableDef, service, via string, values []string, q Query, sqlite bool) (string, []any, error) {
	if q.Namespace == "" && !q.AllNamespaces {
		return "", nil, fmt.Errorf("loom: query needs a namespace")
	}
	limit := clampLimit(q.Limit)
	colType := map[string]string{}
	for _, col := range def.Columns {
		colType[col.Name] = col.Type
	}
	doc := tableDoc(q.versioned)
	from := def.Name + " t"
	if sqlite {
		doc, from = sqliteTableDoc(def), def.Name
	}
	if len(q.Fields) > 0 {
		var pairs []string
		for _, f := range q.Fields {
			if metaField(f) {
				continue
			}
			if _, ok := colType[f]; !ok {
				return "", nil, fmt.Errorf("loom: bad field %q", f)
			}
			pairs = append(pairs, fmt.Sprintf("'%s', %s", f, quoteIdent(f)))
		}
		if !sqlite {
			doc = buildObjectSQL(pairs)
		}
	}
	order, err := groupOrder(q, func(f string) (string, error) {
		if _, ok := colType[f]; !ok {
			return "", fmt.Errorf("loom: bad order field %q", f)
		}
		return quoteIdent(f), nil
	}, sqlite)
	if err != nil {
		return "", nil, err
	}

	var b strings.Builder
	var args []any
	viaCol := quoteIdent(via)
	version := ""
	if q.versioned {
		version = ", " + mirrorVersionColumn
	}
	groupExpr := viaCol + "::text"
	if sqlite {
		groupExpr = viaCol
	}
	fmt.Fprintf(&b, `SELECT %s AS loom_group, id, namespace, updated_at, %s AS loom_doc%s, row_number() OVER (PARTITION BY %s ORDER BY %s) AS loom_rn FROM %s WHERE service=$1`,
		groupExpr, doc, version, viaCol, order, from)
	args = append(args, service)
	if !q.AllNamespaces {
		args = append(args, q.Namespace)
		fmt.Fprintf(&b, " AND namespace=$%d", len(args))
	}
	for _, f := range q.Filters {
		typ, ok := colType[f.Field]
		if !ok {
			return "", nil, fmt.Errorf("loom: bad filter field %q", f.Field)
		}
		if typ == "jsonb" {
			return "", nil, fmt.Errorf("loom: field %q is not a scalar column and cannot be filtered", f.Field)
		}
		if f.Op == "like" {
			if typ != "text" {
				return "", nil, fmt.Errorf("loom: like filter needs a string field, %q is %s", f.Field, typ)
			}
			args = append(args, "%"+f.Value+"%")
			if sqlite {
				fmt.Fprintf(&b, ` AND (loom_lower(%s) LIKE loom_lower($%d) ESCAPE '\')`, quoteIdent(f.Field), len(args))
			} else {
				fmt.Fprintf(&b, " AND %s ILIKE $%d", quoteIdent(f.Field), len(args))
			}
			continue
		}
		op, ok := map[string]string{
			"": "=", "eq": "=", "ne": "<>", "gt": ">", "gte": ">=", "lt": "<", "lte": "<=",
		}[f.Op]
		if !ok {
			return "", nil, fmt.Errorf("loom: bad filter op %q", f.Op)
		}
		var arg any = f.Value
		if sqlite {
			arg, err = sqliteTableArg(f.Field, typ, f.Value)
			if err != nil {
				return "", nil, err
			}
		}
		args = append(args, arg)
		fmt.Fprintf(&b, " AND %s %s $%d", quoteIdent(f.Field), op, len(args))
	}
	groupIn(&b, &args, viaCol, values)
	return groupWrap(b.String(), "loom_doc"+version, limit), args, nil
}

// scanGroups runs a grouped read and hands each (group, row) to fn.
func (c *Client) scanGroups(ctx context.Context, query string, args []any, versioned bool, fn func(string, Row) error) error {
	rows, err := c.db.Query(ctx, query, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var group string
		var r Row
		var version *int // null until Migrate has stamped the row
		var data []byte
		dest := []any{&group, &r.ID, &r.Namespace, &r.UpdatedAt, &data}
		if versioned {
			dest = append(dest, &version)
		}
		if err := rows.Scan(dest...); err != nil {
			return err
		}
		r.Data = data
		if version != nil {
			r.Version = *version
		}
		if err := fn(group, r); err != nil {
			return err
		}
	}
	return rows.Err()
}

// narrowDoc keeps only the named state fields of a JSON document.
func narrowDoc(raw []byte, fields []string) ([]byte, error) {
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, err
	}
	out := map[string]json.RawMessage{}
	for _, f := range fields {
		if v, ok := doc[f]; ok && !metaField(f) {
			out[f] = v
		}
	}
	return json.Marshal(out)
}
