package loom

import (
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/google/uuid"
)

// Conditions as SQL. A list's rows are narrowed by its Query.Where inside
// its own statement, so what a caller may not see is gone before the
// order, the page boundary and the limit count anything. Each comparison
// is typed by its column, and a value the column cannot hold matches no
// row: a caller's attribute never makes the statement fail.
//
// A comparison with NULL is NULL, which WHERE takes for false; Not turns
// round "is it so", never "is it known", so a field that is not set is not
// equal to anything. The exception is a field that cannot be unset, a
// whole number or a boolean: a row from before it was declared has NULL
// there, and reads as 0 or false (rowType.unset).

// relation is where the rows of one entity, aggregate or record are.
type relation struct {
	table string
	// typeCol and typeName pick its rows out of a table of documents;
	// empty for a @table, whose columns are cols by name.
	typeCol, typeName string
	cols              map[string]string
	typ               rowType
}

// rows finds the relation of the declared type named name.
func (c *Client) rows(name string) (relation, error) {
	typ, ok := c.rowType(name)
	if table := c.tables[name]; ok && table != nil {
		rel := relation{table: table.def.Name, cols: map[string]string{}, typ: typ}
		for _, col := range table.def.Columns {
			rel.cols[col.Name] = col.Type
		}
		return rel, nil
	}
	switch {
	case !ok:
	case c.reg.recordDef(name) != nil:
		return relation{table: "loom_records", typeCol: "record_type", typeName: name, typ: typ}, nil
	case c.reg.aggregateDef(name) == nil:
		return relation{table: "loom_entities", typeCol: "entity_type", typeName: name, typ: typ}, nil
	}
	return relation{}, fmt.Errorf("loom: %s has no stored rows to compare", name)
}

// whereSQL writes the predicates of one statement: its arguments, which
// it adds to, and what the relations of its conditions are called.
type whereSQL struct {
	args    *[]any
	sqlite  bool
	service string
	rows    func(name string) (relation, error)
	aliases int
}

// rowScope is the rows a predicate is about: their relation, what the
// statement calls it, and their namespace when the statement reads one.
type rowScope struct {
	rel relation
	as  string
	ns  string
}

func (w *whereSQL) arg(v any) string {
	*w.args = append(*w.args, v)
	return "$" + strconv.Itoa(len(*w.args))
}

// narrowed is the predicate of q.Where over the relation of a list read
// called as, or "" when there is none.
func (q Query) narrowed(args *[]any, name, as, service string, sqlite bool) (string, error) {
	if len(q.Where) == 0 {
		return "", nil
	}
	if q.rows == nil {
		return "", fmt.Errorf("loom: a query's Where needs a client")
	}
	rel, err := q.rows(name)
	if err != nil {
		return "", err
	}
	w := &whereSQL{args: args, sqlite: sqlite, service: service, rows: q.rows}
	row := rowScope{rel: rel, as: as, ns: q.Namespace}
	parts := make([]string, len(q.Where))
	for i, where := range q.Where {
		if parts[i], err = w.where(row, where); err != nil {
			return "", err
		}
	}
	return strings.Join(parts, " AND "), nil
}

func (w *whereSQL) where(row rowScope, where Where) (string, error) {
	return joined(where, "OR", "false", func(conds []Condition) (string, error) { return w.all(row, conds) })
}

func (w *whereSQL) all(row rowScope, conds []Condition) (string, error) {
	return joined(conds, "AND", "true", func(c Condition) (string, error) { return w.condition(row, c) })
}

// joined writes each of in with one, between ops; none is empty.
func joined[T any](in []T, op, empty string, one func(T) (string, error)) (string, error) {
	if len(in) == 0 {
		return empty, nil
	}
	parts := make([]string, len(in))
	for i, v := range in {
		part, err := one(v)
		if err != nil {
			return "", err
		}
		parts[i] = part
	}
	return "(" + strings.Join(parts, " "+op+" ") + ")", nil
}

func (w *whereSQL) condition(row rowScope, c Condition) (string, error) {
	if c.Attr != "" || c.List != "" {
		return "", errUnresolved(c)
	}
	limit := ""
	if c.scoped {
		if !(Where{{c}}).Possible(row.ns) {
			return "false", nil
		}
		if row.ns == "" {
			limit = w.in(row.as+".namespace", "text", c.only) + " AND "
		}
	}
	frag, err := w.comparison(row, c)
	if err != nil {
		return "", err
	}
	if c.Not {
		frag = "NOT COALESCE(" + frag + ", false)"
	}
	return "(" + limit + frag + ")", nil
}

func errUnresolved(c Condition) error {
	return fmt.Errorf("loom: a condition on %q still names a caller's %s%s: resolve it with Grants first", c.Field, c.Attr, c.List)
}

func (w *whereSQL) comparison(row rowScope, c Condition) (string, error) {
	if c.Related != nil {
		return w.related(row, c.Related)
	}
	col, err := w.column(row, c.Field)
	if err != nil {
		return "", err
	}
	var one func([]string) string
	switch c.Op {
	case "", OpEq, OpIn:
		one = func(vals []string) string { return w.equals(col, spellings(vals)) }
	case OpContains:
		one = func(vals []string) string { return w.contains(col, spellings(vals)) }
	case OpBlank:
		return w.blank(col), nil
	default:
		return "", fmt.Errorf("loom: bad condition op %q", c.Op)
	}
	if c.granted == nil {
		return one(c.Values), nil
	}
	if row.ns != "" {
		return one(c.granted[row.ns]), nil
	}
	return joined(sortedKeys(c.granted), "OR", "false", func(ns string) (string, error) {
		return "(" + row.as + ".namespace = " + w.arg(ns) + " AND " + one(c.granted[ns]) + ")", nil
	})
}

// related asks whether a related row exists. probe, below, asks the same
// for a row that is not in the statement.
func (w *whereSQL) related(row rowScope, rel *Related) (string, error) {
	return w.exists(rel, row.as+".namespace", row.ns, func(theirs whereCol, ours string) (string, error) {
		col, err := w.column(row, ours)
		if err != nil {
			return "", err
		}
		return w.same(theirs, col), nil
	})
}

// probe asks whether rel has a row in namespace ns whose On fields equal
// vals, which are in their sorted order.
func (w *whereSQL) probe(rel *Related, ns string, vals []string) (string, error) {
	i := 0
	return w.exists(rel, "", ns, func(theirs whereCol, _ string) (string, error) {
		i++
		return w.equals(theirs, vals[i-1:i]), nil
	})
}

func (w *whereSQL) exists(rel *Related, nsExpr, ns string, on func(theirs whereCol, ours string) (string, error)) (string, error) {
	r, err := w.rows(rel.Entity)
	if err != nil {
		return "", err
	}
	w.aliases++
	inner := rowScope{rel: r, as: "r" + strconv.Itoa(w.aliases), ns: ns}
	if ns != "" {
		nsExpr = w.arg(ns)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "EXISTS (SELECT 1 FROM %s %s WHERE %s.service=%s AND %s.namespace=%s",
		r.table, inner.as, inner.as, w.arg(w.service), inner.as, nsExpr)
	if r.typeCol != "" {
		fmt.Fprintf(&b, " AND %s.%s=%s", inner.as, r.typeCol, w.arg(r.typeName))
	}
	for _, theirs := range sortedKeys(rel.On) {
		col, err := w.column(inner, theirs)
		if err != nil {
			return "", err
		}
		col.unset = nil // a related row is found by what it stores, by index
		frag, err := on(col, rel.On[theirs])
		if err != nil {
			return "", err
		}
		b.WriteString(" AND " + frag)
	}
	more, err := w.all(inner, rel.Where)
	if err != nil {
		return "", err
	}
	b.WriteString(" AND " + more + ")")
	return b.String(), nil
}

// whereCol is a field in a statement: its value, its value as text, and
// its column type, which is "json" in a document. unset is what NULL there
// stands for, when that is not blank.
type whereCol struct {
	typ, sql, text string
	unset          any
}

func (w *whereSQL) column(row rowScope, field string) (whereCol, error) {
	if !fieldRe.MatchString(field) || row.rel.typ.sealed[field] {
		return whereCol{}, fmt.Errorf("loom: bad condition field %q", field)
	}
	col := row.as + "." + quoteIdent(field)
	typ, unset := row.rel.cols[field], row.rel.typ.unset(field)
	switch {
	case field == "id":
		typ = "uuid"
	case field == "namespace":
		typ = "text"
	case row.rel.typeCol != "":
		doc := row.as + ".data"
		if w.sqlite {
			return whereCol{"json", doc + "->'" + field + "'", "(" + sqliteDocTextOf(doc, field) + ")", unset}, nil
		}
		return whereCol{"json", doc + "->'" + field + "'", "(" + doc + "->>'" + field + "')", unset}, nil
	case typ == "":
		return whereCol{}, fmt.Errorf("loom: bad condition field %q", field)
	}
	text := col
	switch {
	case typ == "text":
	case !w.sqlite:
		text = col + "::text"
	case typ == "boolean":
		text = "CASE " + col + " WHEN 1 THEN 'true' WHEN 0 THEN 'false' END"
	case typ != "uuid":
		text = "CAST(" + col + " AS text)"
	}
	return whereCol{typ, col, text, unset}, nil
}

// equals is "col is one of vals".
func (w *whereSQL) equals(col whereCol, vals []string) string {
	var fits []string
	for _, v := range vals {
		switch {
		case isBlankText(v):
		case col.typ == "uuid":
			if isUUID(v) {
				fits = append(fits, strings.ToLower(v))
			}
		case col.typ == "bigint" && !isInt(v),
			col.typ == "boolean" && !kindHas(kindBool, v),
			col.typ == "double precision" && !isFloat(v),
			col.typ == "timestamptz", col.typ == "jsonb":
		default:
			fits = append(fits, v)
		}
	}
	expr, typ := col.sql, col.typ
	if typ == "json" {
		expr, typ = col.text, "text"
	}
	is := w.in(expr, typ, fits)
	if zero, ok := scalarText(col.unset); ok && slices.Contains(fits, zero) {
		is = "(" + is + " OR " + expr + " IS NULL)"
	}
	return is
}

// isFloat reports a number written as scalarText writes it.
func isFloat(v string) bool {
	f, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return false
	}
	text, ok := scalarText(f)
	return ok && text == v
}

// in is "expr, of column type typ, is one of vals", which typ can hold.
func (w *whereSQL) in(expr, typ string, vals []string) string {
	if len(vals) == 0 {
		return "false"
	}
	var native any = vals
	first := any(vals[0])
	switch typ {
	case "bigint":
		ints := make([]int64, len(vals))
		for i, v := range vals {
			ints[i], _ = strconv.ParseInt(v, 10, 64)
		}
		native, first = ints, ints[0]
	case "double precision":
		floats := make([]float64, len(vals))
		for i, v := range vals {
			floats[i], _ = strconv.ParseFloat(v, 64)
		}
		native, first = floats, floats[0]
	case "boolean":
		if len(vals) > 1 {
			return "(" + w.in(expr, typ, vals[:1]) + " OR " + w.in(expr, typ, vals[1:]) + ")"
		}
		first = vals[0] == "true"
		if w.sqlite {
			first = map[bool]int64{true: 1}[vals[0] == "true"]
		}
	}
	if len(vals) == 1 {
		return expr + " = " + w.arg(first)
	}
	if w.sqlite {
		raw, _ := json.Marshal(native) // numbers and strings: cannot fail
		return expr + " IN (SELECT value FROM json_each(" + w.arg(string(raw)) + "))"
	}
	cast := "::" + typ + "[]"
	if typ == "uuid" {
		cast = "::text[]::uuid[]"
	}
	return expr + " = ANY(" + w.arg(native) + cast + ")"
}

// contains is "col is a list with one of vals in it, or a string with one
// of them as a substring".
func (w *whereSQL) contains(col whereCol, vals []string) string {
	if len(vals) == 0 {
		return "false"
	}
	switch col.typ {
	case "text":
		return w.substring(col.text, vals)
	case "jsonb":
		return w.element(col.sql, "'$'", vals)
	case "json":
		doc, path, kind, text := col.sql, "'$'", "jsonb_typeof("+col.sql+")", "string"
		if w.sqlite {
			kind, text = "json_type("+col.sql+")", "text"
		}
		return "CASE " + kind + " WHEN 'array' THEN " + w.element(doc, path, vals) +
			" WHEN '" + text + "' THEN " + w.substring(col.text, vals) + " ELSE false END"
	}
	return "false"
}

func (w *whereSQL) substring(text string, vals []string) string {
	find := "strpos"
	if w.sqlite {
		find = "instr"
	}
	out, _ := joined(vals, "OR", "false", func(v string) (string, error) {
		return find + "(" + text + ", " + w.arg(v) + ") > 0", nil
	})
	return out
}

func (w *whereSQL) element(doc, path string, vals []string) string {
	if w.sqlite {
		// a JSON true is the integer 1 to json_each: read each as its text
		return "EXISTS (SELECT 1 FROM json_each(CASE json_type(" + doc + ", " + path + ") WHEN 'array' THEN " + doc + " ELSE '[]' END) e WHERE " +
			w.in("CASE e.type WHEN 'true' THEN 'true' WHEN 'false' THEN 'false' ELSE CAST(e.value AS text) END", "text", vals) + ")"
	}
	return "EXISTS (SELECT 1 FROM jsonb_array_elements_text(CASE jsonb_typeof(" + doc + ") WHEN 'array' THEN " + doc + " ELSE '[]'::jsonb END) AS e(v) WHERE " +
		w.in("e.v", "text", vals) + ")"
}

// blankText are blankTexts for an IN, and blankJSON the JSON values with
// nothing in them, but for null.
var (
	blankText = "'" + strings.Join(blankTexts, "', '") + "'"
	blankJSON = `'[]', '{}', '"` + strings.Join(blankTexts, `"', '"`) + `"'`
)

func (w *whereSQL) blank(col whereCol) string {
	switch col.typ {
	case "json", "jsonb":
		null := "'null'"
		if !w.sqlite {
			null += "::jsonb"
		}
		is := "COALESCE(" + col.sql + ", " + null + ") IN (" + blankJSON
		if col.unset == nil {
			is += ", " + null
		}
		return is + ")"
	case "text":
		return "COALESCE(" + col.sql + ", '') IN (" + blankText + ")"
	case "uuid":
		return "(" + col.sql + " IS NULL OR " + col.sql + " = '" + uuid.Nil.String() + "')"
	case "timestamptz":
		zero := "'" + zeroTime + "'"
		if w.sqlite {
			zero = "-62135596800000000" // Unix microseconds
		}
		return "(" + col.sql + " IS NULL OR " + col.sql + " = " + zero + ")"
	}
	if col.unset != nil {
		return "false"
	}
	return col.sql + " IS NULL"
}

// uuidText is a string that ::uuid takes, in the spelling Loom writes.
const uuidText = `'^[0-9a-fA-F]{8}(-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}$'`

// same is "a related row's field equals this row's, which is not blank".
// The related side keeps its own type, for an index on it to serve.
func (w *whereSQL) same(theirs, ours whereCol) string {
	if zero, ok := scalarText(ours.unset); ok {
		ours.text = "COALESCE(" + ours.text + ", '" + zero + "')"
		if ours.typ != "json" {
			ours.sql = "COALESCE(" + ours.sql + ", " + zero + ")" // 0 or false
		}
	}
	eq := theirs.text + " = " + ours.text
	switch {
	case theirs.typ == ours.typ && theirs.typ != "json":
		eq = theirs.sql + " = " + ours.sql
	case theirs.typ == "uuid" && w.sqlite:
		eq = theirs.sql + " = lower(" + ours.text + ")"
	case theirs.typ == "uuid":
		eq = theirs.sql + " = CASE WHEN " + ours.text + " ~ " + uuidText + " THEN (" + ours.text + ")::uuid END"
	}
	return "(" + eq + " AND NOT " + w.blank(ours) + ")"
}
