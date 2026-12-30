package loom

import (
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/jsondoc"
)

// What a rule says of a row. A Condition compares one field of a row, or
// asks for a related row; Grants is what the caller it is asked for holds.
// Once the caller's values are in place a Condition is the same predicate
// everywhere: a list puts it in its WHERE clause (row_rule_sql.go) and a
// read of one row, or of a page already read, tests it on the document
// (row_rule_match.go).

// The ways a Condition compares its field.
const (
	// OpEq is one value; the empty Op means the same.
	OpEq = "eq"
	// OpIn is any one of several values.
	OpIn = "in"
	// OpContains is a list that has one of the values in it, or a string
	// that has one of them as a substring, case and all.
	OpContains = "contains"
	// OpBlank is a field with nothing in it: null, "", the zero uuid, the
	// zero time, or an empty list. 0 and false are values. The zero time is
	// the instant in a @table's time column; elsewhere it is the one text
	// Loom writes for it, and a string that spells it otherwise is a value.
	OpBlank = "blank"
)

// Condition is one thing a row must satisfy. Field is a state field in
// snake case, or "id" or "namespace". What it is compared with is exactly
// one of Values, Attr and List, and nothing for OpBlank. Not turns the
// comparison round.
//
// A caller without the attribute or the list a condition names fails it,
// with Not as without: a grant that is missing never lets a row through.
type Condition struct {
	Field string
	Op    string
	Not   bool
	// Values are literals, as text: a uuid, a whole number, true or false.
	Values []string
	// Attr names one of the caller's attributes (Grants.Attrs).
	Attr string
	// List names one of the caller's lists (Grants.Lists). Each row is
	// compared with the list of its own namespace.
	List string
	// Related, set instead of Field, asks whether a related row exists.
	Related *Related

	// granted is List resolved: its values by namespace. only, when scoped,
	// is the namespaces the condition can hold in.
	granted map[string][]string
	scoped  bool
	only    []string
}

// Related is a row of another entity, @table aggregate or record of the
// same service, in the namespace of the row the condition is about.
type Related struct {
	Entity string
	// On pairs a field of the related row with the field of this row that
	// it equals. A blank field is related to nothing.
	On map[string]string
	// Where is what else the related row must satisfy.
	Where []Condition
}

// Where is a predicate over rows: alternatives, of which one must hold,
// each of them conditions that must all hold. No alternatives match no row.
type Where [][]Condition

// Grants is what a caller holds for rules to compare.
type Grants struct {
	Attrs map[string]string
	// Lists is the caller's lists of values, by namespace and then by name:
	// the regions it covers in one namespace say nothing of another.
	Lists map[string]map[string][]string
}

// Holds reports whether the rule is one for this caller at all: it has
// every attribute value of Caller and CallerIn, and every attribute Own
// compares with.
func (r Rule) Holds(g Grants) bool {
	for attr, want := range r.Caller {
		if have, ok := g.Attrs[attr]; !ok || have != want {
			return false
		}
	}
	for attr, any := range r.CallerIn {
		if have, ok := g.Attrs[attr]; !ok || !slices.Contains(any, have) {
			return false
		}
	}
	for _, attr := range r.Own {
		if g.Attrs[attr] == "" {
			return false
		}
	}
	return true
}

// Conditions is what the rule asks of the row, for this caller: Own as
// comparisons, then Where.
func (r Rule) Conditions(g Grants) []Condition {
	out := make([]Condition, 0, len(r.Own)+len(r.Where))
	for _, f := range sortedKeys(r.Own) {
		out = append(out, Condition{Field: f, Attr: r.Own[f]})
	}
	return g.Resolve(append(out, r.Where...))
}

// RowRules reports whether the rule asks anything of the row.
func (r Rule) RowRules() bool { return len(r.Own)+len(r.Where) > 0 }

// Fields names the fields of the row the rule reads, sorted.
func (r Rule) Fields() []string {
	seen := map[string]bool{}
	for f := range r.Own {
		seen[f] = true
	}
	for _, c := range r.Where {
		c.reads(seen)
	}
	return sortedKeys(seen)
}

func (c Condition) reads(seen map[string]bool) {
	if c.Related == nil {
		seen[c.Field] = true
		return
	}
	for _, f := range c.Related.On {
		seen[f] = true
	}
}

// Resolve puts the caller's values into conditions. A condition with
// nothing to compare is kept, and matches no row.
func (g Grants) Resolve(conds []Condition) []Condition {
	out := make([]Condition, len(conds))
	for i, c := range conds {
		out[i] = g.resolve(c)
	}
	return out
}

func (g Grants) resolve(c Condition) Condition {
	switch {
	case c.Related != nil:
		rel := *c.Related
		rel.Where = g.Resolve(rel.Where)
		c.Related = &rel
		// what one inside needs, the whole needs: "no such row" must not
		// hold because the caller's side of the comparison is missing
		for _, in := range rel.Where {
			if in.scoped {
				c.limit(in.only)
			}
		}
	case c.Attr != "":
		if v := g.Attrs[c.Attr]; isBlankText(v) {
			c.limit(nil)
		} else {
			c.Values = []string{v}
		}
		c.Attr = ""
	case c.List != "":
		c.granted = map[string][]string{}
		for ns, lists := range g.Lists {
			if vals := present(lists[c.List]); len(vals) > 0 {
				c.granted[ns] = vals
			}
		}
		c.List = ""
		c.limit(sortedKeys(c.granted))
	}
	return c
}

// limit narrows the namespaces a condition can hold in.
func (c *Condition) limit(only []string) {
	if c.scoped {
		only = slices.DeleteFunc(slices.Clone(only), func(ns string) bool { return !slices.Contains(c.only, ns) })
	}
	c.scoped, c.only = true, only
}

// Possible reports whether resolved conditions could hold for some row in
// namespace ns, or in any when ns is empty: false when the caller lacks a
// grant they need.
func (w Where) Possible(ns string) bool {
	return slices.ContainsFunc(w, func(conds []Condition) bool {
		var all Condition
		for _, c := range conds {
			if c.scoped {
				all.limit(c.only)
			}
		}
		if !all.scoped {
			return true
		}
		return len(all.only) > 0 && (ns == "" || slices.Contains(all.only, ns))
	})
}

// Always reports whether the predicate asks nothing of the row.
func (w Where) Always() bool {
	return slices.ContainsFunc(w, func(conds []Condition) bool { return len(conds) == 0 })
}

// zeroTime is a time field nobody set, as a document has it.
const zeroTime = "0001-01-01T00:00:00Z"

// blankTexts are the strings that stand for nothing.
var blankTexts = []string{"", uuid.Nil.String(), zeroTime}

func isBlankText(s string) bool { return slices.Contains(blankTexts, s) }

func present(vals []string) []string {
	return slices.DeleteFunc(slices.Clone(vals), isBlankText)
}

// spellings are the texts that say one of vals: a uuid is stored in lower
// case, whichever way the caller's attribute has it.
func spellings(vals []string) []string {
	out := make([]string, 0, len(vals))
	for _, v := range present(vals) {
		out = append(out, v)
		if low := strings.ToLower(v); low != v && isUUID(v) {
			out = append(out, low)
		}
	}
	return out
}

// isUUID is uuid.Parse for the one spelling Loom writes.
func isUUID(s string) bool {
	_, err := uuid.Parse(s)
	return err == nil && len(s) == 36
}

func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// --- what a condition may say of a type ---

// The kinds of state field a condition can tell apart.
const (
	kindText  = "string"
	kindUUID  = "uuid"
	kindInt   = "int"
	kindBool  = "bool"
	kindList  = "list"
	kindOther = "other" // a time, a float, an object, a list of those: blank or not
)

// rowType is an entity, aggregate or record as conditions see it.
type rowType struct {
	fields map[string]string // state field → kind
	sealed map[string]bool   // encrypted at rest: not comparable
	types  map[string]reflect.Type
}

// unset is what a field reads as in a row stored without it, or with null,
// as rows from before the field was declared are: 0 for a whole number. It
// is nil when that is blank, just as null is.
func (t rowType) unset(field string) any {
	typ := t.types[field]
	if typ == nil {
		return nil
	}
	raw, err := json.Marshal(map[string]any{field: reflect.Zero(typ).Interface()})
	if err != nil {
		return nil
	}
	doc, err := jsondoc.Decode(raw)
	if err != nil || blankValue(doc[field]) {
		return nil
	}
	return doc[field]
}

// rowType finds the declared type named name.
func (c *Client) rowType(name string) (rowType, bool) {
	if agg := c.reg.aggregateDef(name); agg != nil {
		return newRowType(agg.NewState(), agg.StatePII, agg.StateSecret), true
	}
	if rec := c.reg.recordDef(name); rec != nil {
		return newRowType(rec.NewState(), rec.StatePII, rec.StateSecret), true
	}
	for _, p := range c.reg.Projections {
		if p.Entity == name {
			return newRowType(p.NewState(), p.PII), true
		}
	}
	return rowType{}, false
}

func newRowType(state any, sealed ...[]string) rowType {
	out := rowType{fields: map[string]string{"id": kindUUID, "namespace": kindText}, sealed: map[string]bool{}, types: map[string]reflect.Type{}}
	for _, names := range sealed {
		for _, f := range names {
			out.sealed[f] = true
		}
	}
	t := reflect.TypeOf(state)
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t.Kind() != reflect.Struct {
		return out
	}
	for i := range t.NumField() {
		name, _, _ := strings.Cut(t.Field(i).Tag.Get("json"), ",")
		if name != "" && name != "-" {
			out.fields[name] = fieldKind(t.Field(i).Type)
			out.types[name] = t.Field(i).Type
		}
	}
	return out
}

func fieldKind(t reflect.Type) string {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	switch {
	case t == reflect.TypeOf(uuid.UUID{}):
		return kindUUID
	case t == reflect.TypeOf(json.RawMessage{}), t == reflect.TypeOf([]byte{}):
		return kindOther
	}
	switch t.Kind() {
	case reflect.String:
		return kindText
	case reflect.Int, reflect.Int32, reflect.Int64:
		return kindInt
	case reflect.Bool:
		return kindBool
	case reflect.Slice:
		if el := fieldKind(t.Elem()); el != kindList && el != kindOther {
			return kindList
		}
	}
	return kindOther
}

// CheckRules reports the first of an operation's rules that says something
// its rows cannot answer: a field name does not have, one that is
// encrypted at rest, a comparison its type has no meaning for, a related
// entity this service does not store. name is the entity, aggregate or
// record the rules are about.
func (c *Client) CheckRules(name string, rules []Rule) error {
	for _, r := range rules {
		if err := c.CheckConditions(name, r.Where); err != nil {
			return err
		}
	}
	return nil
}

// CheckConditions is CheckRules for conditions on their own.
func (c *Client) CheckConditions(name string, conds []Condition) error {
	if len(conds) == 0 {
		return nil
	}
	typ, ok := c.rowType(name)
	if !ok {
		return fmt.Errorf("loom: %s has no rows for a rule to compare", name)
	}
	for _, cond := range conds {
		if err := c.checkCondition(name, typ, cond); err != nil {
			return err
		}
	}
	return nil
}

func (c *Client) checkCondition(name string, typ rowType, cond Condition) error {
	if cond.Related != nil {
		if cond.Field != "" || cond.Op != "" || cond.sources() > 0 {
			return fmt.Errorf("loom: a rule of %s compares a field and asks for a related row in one condition", name)
		}
		return c.checkRelated(name, typ, *cond.Related)
	}
	bad := func(format string, args ...any) error {
		return fmt.Errorf("loom: a rule compares %s.%s: %s", name, cond.Field, fmt.Sprintf(format, args...))
	}
	kind, ok := typ.fields[cond.Field]
	switch {
	case !ok:
		return bad("there is no such field")
	case typ.sealed[cond.Field]:
		return bad("it is encrypted at rest")
	}
	if cond.Op == OpBlank {
		if cond.sources() > 0 {
			return bad("blank takes no value")
		}
		return nil
	}
	if cond.sources() != 1 && !cond.scoped {
		return bad("it needs exactly one of a value, an attribute and a list")
	}
	switch cond.Op {
	case "", OpEq, OpIn:
		if kind == kindList || kind == kindOther {
			return bad("its type can only be blank, or a list contain a value")
		}
		if cond.Op != OpIn && len(cond.Values) > 1 {
			return bad("%q takes one value", OpEq)
		}
	case OpContains:
		if kind != kindList && kind != kindText {
			return bad("only a string, or a list of strings, uuids, whole numbers or booleans, contains a value")
		}
	default:
		return bad("there is no comparison %q", cond.Op)
	}
	for _, v := range cond.Values {
		if isBlankText(v) {
			return bad("a blank value is compared with %q", OpBlank)
		}
		if !kindHas(kind, v) {
			return bad("%q is not a %s", v, kind)
		}
	}
	return nil
}

// kindHas reports whether a field of kind can hold the literal v.
func kindHas(kind, v string) bool {
	switch kind {
	case kindUUID:
		return isUUID(v)
	case kindInt:
		return isInt(v)
	case kindBool:
		return v == "true" || v == "false"
	}
	return true
}

// isInt reports a whole number written the one way JSON writes it.
func isInt(v string) bool {
	n, err := strconv.ParseInt(v, 10, 64)
	return err == nil && strconv.FormatInt(n, 10) == v
}

func (c Condition) sources() int {
	n := 0
	for _, set := range []bool{len(c.Values) > 0, c.Attr != "", c.List != "", c.granted != nil} {
		if set {
			n++
		}
	}
	return n
}

func (c *Client) checkRelated(name string, typ rowType, rel Related) error {
	other, ok := c.rowType(rel.Entity)
	if _, err := c.rows(rel.Entity); err != nil || !ok {
		return fmt.Errorf("loom: a rule of %s asks for a related %s: this service stores no rows of it (an aggregate needs @table)", name, rel.Entity)
	}
	if len(rel.On)+len(rel.Where) == 0 {
		return fmt.Errorf("loom: a rule of %s asks for any %s at all", name, rel.Entity)
	}
	for _, theirs := range sortedKeys(rel.On) {
		for _, side := range []struct {
			name, field string
			typ         rowType
		}{{rel.Entity, theirs, other}, {name, rel.On[theirs], typ}} {
			kind, ok := side.typ.fields[side.field]
			if !ok || side.typ.sealed[side.field] || kind == kindList || kind == kindOther {
				return fmt.Errorf("loom: a rule of %s relates %s by %s.%s, which is not a plain field stored in the clear", name, rel.Entity, side.name, side.field)
			}
		}
	}
	return c.CheckConditions(rel.Entity, rel.Where)
}

// scalarText is a document's value as text: how it is compared. ok is
// false for null, for a list or an object, and for a number that was
// rounded.
func scalarText(v any) (string, bool) {
	switch v := v.(type) {
	case string:
		return v, true
	case bool:
		return strconv.FormatBool(v), true
	case json.Number:
		return v.String(), true
	case float64:
		if jsondoc.Rounded(v) {
			return "", false
		}
		if v == float64(int64(v)) {
			return strconv.FormatInt(int64(v), 10), true
		}
		return strconv.FormatFloat(v, 'g', -1, 64), true
	case time.Time:
		return v.Format(time.RFC3339Nano), true
	case fmt.Stringer:
		return v.String(), true
	}
	switch rv := reflect.ValueOf(v); rv.Kind() {
	case reflect.String:
		return rv.String(), true
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return strconv.FormatInt(rv.Int(), 10), true
	}
	return "", false
}
