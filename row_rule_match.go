package loom

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/go-apis/loom/internal/jsondoc"
)

// Conditions on documents already read: one row a caller asks for by id, a
// command's target, the rows of a page whose fields are each shown or not.
// The answers are those the same conditions give in a list's statement
// (row_rule_sql.go), whole numbers past 2^53 included: Loom reads its
// documents with jsondoc.Decode, which keeps them exact. One brought here
// already rounded to a float64 is compared with nothing.

// probeChunk bounds the related rows one statement asks after.
const probeChunk = 50

// MatchRows reports, for each document of the entity, record or aggregate
// of this service named name, whether every predicate holds for it. A
// document is its state by snake-case field, with "id" and "namespace"; a
// field it lacks is what the state has when nobody set it, and a whole
// number of 2^53 or more is an int64 or a json.Number: a float64 that large
// matches no comparison. Related rows are read as they are stored now, for
// all the documents together. Conditions are the caller's own, resolved
// (Grants.Resolve).
func (c *Client) MatchRows(ctx context.Context, name string, docs []map[string]any, where ...Where) ([]bool, error) {
	return c.matchRows(ctx, c.db, name, docs, where)
}

// Match is MatchRows for one document and no database: a predicate that
// comes down to a related row is an error, and does not hold.
func (w Where) Match(doc map[string]any) (bool, error) {
	var plain Where
	for _, conds := range w {
		if !slices.ContainsFunc(conds, func(c Condition) bool { return c.Related != nil }) {
			plain = append(plain, conds)
		}
	}
	m := rowMatcher{asked: map[string]int{}}
	if m.every(doc, []Where{plain}) || m.err != nil {
		return m.err == nil, m.err
	}
	if m.every(doc, []Where{w}) && m.err == nil {
		if len(m.probes) == 0 {
			return true, nil
		}
		return false, fmt.Errorf("loom: a rule asks for a related %s, and there is no database to ask", m.probes[0].rel.Entity)
	}
	return false, m.err
}

func (c *Client) matchRows(ctx context.Context, db querier, name string, docs []map[string]any, where []Where) ([]bool, error) {
	m := rowMatcher{asked: map[string]int{}}
	m.typ, _ = c.rowType(name)
	if table := c.tables[name]; table != nil {
		m.table = table.def
	}
	out := make([]bool, len(docs))
	for i, doc := range docs { // what it takes to know
		out[i] = m.every(doc, where)
	}
	if m.err != nil || len(m.probes) == 0 {
		return out, m.err
	}
	if err := m.read(ctx, c, db); err != nil {
		return nil, err
	}
	for i, doc := range docs {
		out[i] = m.every(doc, where)
	}
	return out, m.err
}

// rowMatcher tests documents. It goes over them twice when conditions ask
// for related rows: once to collect what to ask, taking every answer for
// yes, and once with the answers.
type rowMatcher struct {
	typ    rowType
	table  *TableDef      // where the documents are stored, if in one
	asked  map[string]int // probe → its place in probes
	probes []rowProbe
	found  map[int]bool // nil until read
	err    error
}

type rowProbe struct {
	rel  *Related
	ns   string
	vals []string // of rel.On, sorted by the related field
}

func (m *rowMatcher) every(doc map[string]any, where []Where) bool {
	if doc == nil {
		return false
	}
	ok := true
	for _, w := range where {
		ok = m.any(doc, w) && ok
	}
	return ok
}

func (m *rowMatcher) any(doc map[string]any, w Where) bool {
	ok := false
	for _, conds := range w {
		// the related ones last: they are only asked when the rest hold
		ok = m.all(doc, conds, false) && m.all(doc, conds, true) || ok
	}
	return ok
}

func (m *rowMatcher) all(doc map[string]any, conds []Condition, related bool) bool {
	ok := true
	for _, c := range conds {
		if (c.Related != nil) == related {
			ok = m.holds(doc, c) && ok
		}
	}
	return ok
}

func (m *rowMatcher) holds(doc map[string]any, c Condition) bool {
	if c.Attr != "" || c.List != "" {
		m.err = errUnresolved(c)
		return false
	}
	ns, _ := doc["namespace"].(string)
	if c.scoped && !slices.Contains(c.only, ns) {
		return false
	}
	if c.Related != nil {
		if ns == "" {
			return false
		}
		for _, ours := range c.Related.On {
			if jsondoc.Rounded(m.value(doc, ours)) {
				return false
			}
		}
		is, known := m.exists(doc, ns, c.Related)
		return !known || is != c.Not
	}
	vals := c.Values
	if c.granted != nil {
		vals = c.granted[ns]
	}
	v := m.value(doc, c.Field)
	if c.Op != OpBlank && inexact(v) {
		return false
	}
	var is bool
	switch c.Op {
	case "", OpEq, OpIn:
		text, ok := scalarText(v)
		is = ok && slices.Contains(spellings(vals), text)
	case OpContains:
		is = containsAny(v, spellings(vals))
	case OpBlank:
		is = blankValue(v) || m.zeroInstant(c.Field, v)
	default:
		m.err = fmt.Errorf("loom: bad condition op %q", c.Op)
		return false
	}
	return is != c.Not
}

// value is a field of a document, as a list's statement takes it.
func (m *rowMatcher) value(doc map[string]any, field string) any {
	if v := doc[field]; v != nil {
		return v
	}
	return m.typ.unset(field)
}

// zeroInstant reports the zero time in a time column of a @table. The
// column holds an instant, which PostgreSQL writes on the session's clock:
// with an offset, to the second if need be, and in the year before 1 as BC.
func (m *rowMatcher) zeroInstant(field string, v any) bool {
	text, ok := v.(string)
	if !ok || m.table == nil || !slices.ContainsFunc(m.table.Columns, func(col TableColumn) bool {
		return col.Name == field && col.Type == "timestamptz"
	}) {
		return false
	}
	if bc, ok := strings.CutSuffix(text, " BC"); ok {
		text = "0000" + strings.TrimPrefix(bc, "0001")
	}
	for _, layout := range []string{time.RFC3339Nano, "2006-01-02T15:04:05.999999999Z07:00:00"} {
		if at, err := time.Parse(layout, text); err == nil {
			return at.IsZero()
		}
	}
	return false
}

// inexact reports a number that was rounded, or a list with one in it.
func inexact(v any) bool {
	list, _ := v.([]any)
	return jsondoc.Rounded(v) || slices.ContainsFunc(list, jsondoc.Rounded)
}

func containsAny(v any, vals []string) bool {
	switch v := v.(type) {
	case string:
		return slices.ContainsFunc(vals, func(part string) bool { return strings.Contains(v, part) })
	case []any:
		return slices.ContainsFunc(v, func(el any) bool {
			text, ok := scalarText(el)
			return ok && slices.Contains(vals, text)
		})
	}
	return false
}

func blankValue(v any) bool {
	switch v := v.(type) {
	case nil:
		return true
	case []any:
		return len(v) == 0
	case map[string]any:
		return len(v) == 0
	}
	text, ok := scalarText(v)
	return ok && isBlankText(text)
}

// exists answers from what was read. A blank field of the document is
// related to nothing, which needs no asking.
func (m *rowMatcher) exists(doc map[string]any, ns string, rel *Related) (is, known bool) {
	p := rowProbe{rel: rel, ns: ns}
	for _, theirs := range sortedKeys(rel.On) {
		text, ok := scalarText(m.value(doc, rel.On[theirs]))
		if !ok || isBlankText(text) {
			return false, true
		}
		p.vals = append(p.vals, text)
	}
	raw, _ := json.Marshal(append([]string{ns}, p.vals...)) // strings: cannot fail
	key := fmt.Sprintf("%p%s", rel, raw)
	i, ok := m.asked[key]
	if !ok {
		i = len(m.probes)
		m.asked[key] = i
		m.probes = append(m.probes, p)
	}
	if m.found == nil {
		return false, false
	}
	return m.found[i], true
}

func (m *rowMatcher) read(ctx context.Context, c *Client, db querier) error {
	m.found = map[int]bool{}
	for from := 0; from < len(m.probes); from += probeChunk {
		var args []any
		w := &whereSQL{args: &args, sqlite: c.pool == nil, service: c.reg.Service, rows: c.rows}
		var parts []string
		for i := from; i < min(from+probeChunk, len(m.probes)); i++ {
			p := m.probes[i]
			frag, err := w.probe(p.rel, p.ns, p.vals)
			if err != nil {
				return err
			}
			parts = append(parts, fmt.Sprintf("SELECT %d WHERE %s", i, frag))
		}
		rows, err := db.Query(ctx, strings.Join(parts, " UNION ALL "), args...)
		if err != nil {
			return err
		}
		for rows.Next() {
			var i int
			if err := rows.Scan(&i); err != nil {
				rows.Close()
				return err
			}
			m.found[i] = true
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
	}
	return nil
}
