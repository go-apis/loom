package gateway

import (
	"fmt"
	"sort"
	"strings"
)

// Catalogue is the composed schema as a caller names it: every command
// (a mutation) and every read (a query), with the types they take and
// return. It is read once from the gateway's own introspection, so an
// operation exists here exactly when it exists on the gateway —
// generated, declared or hand-written. The MCP server and the REST
// handler both write their documents from it.
type Catalogue struct {
	Ops   map[string]*Operation
	Types map[string]*TypeDef
	// Streams is the subscriptions, by name. They are no part of Ops:
	// neither MCP nor REST runs one.
	Streams map[string]Field
	names   []string // sorted
}

// An Operation's kinds.
const (
	KindCommand = "command"
	KindRead    = "read"
)

// Operation is one command or read.
type Operation struct {
	Kind string // command or read
	Field
}

// Field is a field, an argument or an input field.
type Field struct {
	Name string
	Doc  string
	Type TypeRef
	Args []Field
}

// TypeRef is a type as a field refers to it.
type TypeRef struct {
	// Text is the reference as GraphQL writes it: "[OrderLine!]!".
	Text string
	// Name is the named type under the wrappers.
	Name string
	List bool
	// Required is a non-null outermost wrapper.
	Required bool
}

// TypeDef is a type of the schema.
type TypeDef struct {
	Kind   string // OBJECT, INPUT_OBJECT, ENUM, SCALAR…
	Name   string
	Doc    string
	Fields []Field // an object's fields, or an input object's
	Values []string
}

// NewCatalogue reads the catalogue from what Executor.Introspect answers.
func NewCatalogue(schema map[string]any) (*Catalogue, error) {
	c := &Catalogue{Ops: map[string]*Operation{}, Types: map[string]*TypeDef{}, Streams: map[string]Field{}}
	for _, raw := range list(schema["types"]) {
		t := object(raw)
		td := &TypeDef{Kind: str(t["kind"]), Name: str(t["name"]), Doc: str(t["description"])}
		for _, f := range list(t["fields"]) {
			td.Fields = append(td.Fields, fieldOf(object(f)))
		}
		for _, f := range list(t["inputFields"]) {
			td.Fields = append(td.Fields, fieldOf(object(f)))
		}
		for _, v := range list(t["enumValues"]) {
			td.Values = append(td.Values, str(object(v)["name"]))
		}
		c.Types[td.Name] = td
	}
	roots := []struct{ key, kind string }{{"queryType", KindRead}, {"mutationType", KindCommand}}
	for _, root := range roots {
		name := str(object(schema[root.key])["name"])
		if name == "" {
			continue
		}
		rt := c.Types[name]
		if rt == nil {
			return nil, fmt.Errorf("gateway: the schema names root type %q and does not define it", name)
		}
		for _, f := range rt.Fields {
			if _, dup := c.Ops[f.Name]; dup {
				return nil, fmt.Errorf("gateway: %q is both a command and a read", f.Name)
			}
			c.Ops[f.Name] = &Operation{Kind: root.kind, Field: f}
			c.names = append(c.names, f.Name)
		}
	}
	sort.Strings(c.names)
	if rt := c.Types[str(object(schema["subscriptionType"])["name"])]; rt != nil {
		for _, f := range rt.Fields {
			c.Streams[f.Name] = f
		}
	}
	return c, nil
}

func fieldOf(f map[string]any) Field {
	out := Field{Name: str(f["name"]), Doc: str(f["description"]), Type: refOf(object(f["type"]))}
	for _, a := range list(f["args"]) {
		out.Args = append(out.Args, fieldOf(object(a)))
	}
	return out
}

func refOf(t map[string]any) TypeRef {
	ref := TypeRef{Required: str(t["kind"]) == "NON_NULL"}
	ref.Text = refText(t, &ref)
	return ref
}

func refText(t map[string]any, ref *TypeRef) string {
	switch str(t["kind"]) {
	case "NON_NULL":
		return refText(object(t["ofType"]), ref) + "!"
	case "LIST":
		ref.List = true
		return "[" + refText(object(t["ofType"]), ref) + "]"
	default:
		ref.Name = str(t["name"])
		return ref.Name
	}
}

// Leaf reports whether a field is selected with no sub-selection.
func (c *Catalogue) Leaf(t TypeRef) bool {
	td := c.Types[t.Name]
	return td == nil || (td.Kind != "OBJECT" && td.Kind != "INTERFACE" && td.Kind != "UNION")
}

// Search ranks operations against the words of query: every word must
// appear in the name or the description, a name match first.
// Only operations visible reports true for are returned; it is asked
// last, of matches only, and no more often than the limit needs.
func (c *Catalogue) Search(query, kind string, limit int, visible func(*Operation) bool) []*Operation {
	words := strings.Fields(strings.ToLower(query))
	type hit struct {
		op    *Operation
		score int
	}
	var hits []hit
	for _, name := range c.names {
		op := c.Ops[name]
		if kind != "" && op.Kind != kind {
			continue
		}
		lname, ldesc := strings.ToLower(name), strings.ToLower(op.Doc)
		score, ok := 0, true
		for _, w := range words {
			switch {
			case strings.Contains(lname, w):
				score += 2
			case strings.Contains(ldesc, w):
				score++
			default:
				ok = false
			}
		}
		if ok {
			hits = append(hits, hit{op, score})
		}
	}
	sort.SliceStable(hits, func(i, j int) bool { return hits[i].score > hits[j].score })
	out := []*Operation{}
	for _, h := range hits {
		if len(out) == limit {
			break
		}
		if visible(h.op) {
			out = append(out, h.op)
		}
	}
	return out
}

// DescribeType is a type as a caller fills it in or reads it: an input
// object's fields nest (to depth, since inputs may nest inputs), an
// enum lists its values, an object lists its fields by reference.
func (c *Catalogue) DescribeType(name string, depth int, hidden map[string]string) map[string]any {
	td := c.Types[name]
	if td == nil {
		return nil
	}
	out := map[string]any{"type": td.Name, "kind": strings.ToLower(td.Kind)}
	if td.Doc != "" {
		out["description"] = td.Doc
	}
	if len(td.Values) > 0 {
		out["values"] = td.Values
	}
	if len(td.Fields) > 0 {
		out["fields"] = c.DescribeFields(td.Fields, td.Kind == "INPUT_OBJECT", depth, hidden)
	}
	return out
}

// DescribeFields is fields as a caller fills them in or reads them.
// hidden names the ones hidden from the caller, each with what a
// caller must be to be shown it: they are listed, and marked.
func (c *Catalogue) DescribeFields(fields []Field, nest bool, depth int, hidden map[string]string) []map[string]any {
	out := make([]map[string]any, 0, len(fields))
	for _, f := range fields {
		d := map[string]any{"name": f.Name, "type": f.Type.Text}
		if when := hidden[f.Name]; when != "" {
			d["hidden"] = "hidden from you: shown when " + when
		}
		if f.Doc != "" {
			d["description"] = f.Doc
		}
		if td := c.Types[f.Type.Name]; td != nil {
			switch {
			case td.Kind == "ENUM":
				d["values"] = td.Values
			case td.Kind == "INPUT_OBJECT" && nest && depth > 0:
				d["fields"] = c.DescribeFields(td.Fields, true, depth-1, nil)
			}
		}
		out = append(out, d)
	}
	return out
}

// selection writes the sub-selection for a value of type t. With no
// paths it is every field readable without arguments and without a
// sub-selection of its own; with paths ("total", "lines.sku") it is
// exactly those, each segment checked against the type so nothing a
// caller wrote reaches the document unchecked.
//
// deep is how far the default reaches into fields that are objects
// themselves: zero for a read, whose rows stay flat unless asked, and
// more for a command, whose whole answer (a plan and its events) is
// what the caller came for.
//
// A field hidden from the caller (see hides) is left out of the default
// and noted in v.Left, and asking for one by name is refused: the
// caller is told a field is not for it, never handed an empty one.
func (c *Catalogue) selection(t TypeRef, paths []string, deep int, v *View) (string, error) {
	if c.Leaf(t) {
		if len(paths) > 0 {
			return "", fmt.Errorf("%s has no fields to choose", t.Name)
		}
		return "", nil
	}
	td := c.Types[t.Name]
	if len(paths) == 0 {
		var names []string
		hidden := v.hides(td.Name)
		for _, f := range td.Fields {
			switch {
			case NeedsArgs(f):
			case hidden[f.Name] != "":
				v.leave(td.Name, f.Name, hidden[f.Name])
			case c.Leaf(f.Type):
				names = append(names, f.Name)
			case deep > 0:
				sub, err := c.selection(f.Type, nil, deep-1, v)
				if err != nil {
					return "", err
				}
				names = append(names, f.Name+sub)
			}
		}
		if len(names) == 0 {
			names = []string{"__typename"}
		}
		return " { " + strings.Join(names, " ") + " }", nil
	}
	// group paths by their first segment, in the order first asked
	var order []string
	rest := map[string][]string{}
	for _, p := range paths {
		head, tail, nested := strings.Cut(strings.TrimSpace(p), ".")
		if head == "" {
			return "", fmt.Errorf("an empty field name in %q", p)
		}
		if _, seen := rest[head]; !seen {
			order = append(order, head)
			rest[head] = nil
		}
		if nested {
			rest[head] = append(rest[head], tail)
		}
	}
	var b strings.Builder
	b.WriteString(" {")
	for _, name := range order {
		var f *Field
		for i := range td.Fields {
			if td.Fields[i].Name == name {
				f = &td.Fields[i]
			}
		}
		if f == nil {
			return "", fmt.Errorf("%s has no field %q", td.Name, name)
		}
		if NeedsArgs(*f) {
			return "", fmt.Errorf("%s.%s takes arguments and cannot be chosen here", td.Name, name)
		}
		if when := v.hides(td.Name)[name]; when != "" {
			return "", &HiddenError{Type: td.Name, Field: name, When: when}
		}
		sub, err := c.selection(f.Type, rest[name], deep, v)
		if err != nil {
			return "", err
		}
		b.WriteString(" " + name + sub)
	}
	b.WriteString(" }")
	return b.String(), nil
}

// View is one caller's sight of the schema while a document is built:
// which fields of a type are hidden from it, and which the default
// selection left out because of that.
type View struct {
	// Hidden answers a type's fields hidden from the caller, each with
	// what a caller must be to be shown it. Nil hides nothing.
	Hidden func(typ string) map[string]string
	// Left says each field left out: "Parcel.insuredCents (shown when …)".
	Left []string
	seen map[string]bool
}

func (v *View) hides(typ string) map[string]string {
	if v == nil || v.Hidden == nil {
		return nil
	}
	return v.Hidden(typ)
}

func (v *View) leave(typ, field, when string) {
	key := typ + "." + field
	if v.seen[key] {
		return
	}
	if v.seen == nil {
		v.seen = map[string]bool{}
	}
	v.seen[key] = true
	v.Left = append(v.Left, fmt.Sprintf("%s (shown when %s)", key, when))
}

// FieldHidden is the `extensions.code` of a refusal to show a field.
const FieldHidden = "FIELD_HIDDEN"

// HiddenError refuses a field asked for by name that is hidden from the
// caller.
type HiddenError struct{ Type, Field, When string }

func (e *HiddenError) Error() string {
	return fmt.Sprintf("%s.%s is hidden from you: it is shown when %s. Leave it out", e.Type, e.Field, e.When)
}

// Extensions says the same to a program (gqlerrors.ExtendedError).
func (e *HiddenError) Extensions() map[string]any { return map[string]any{"code": FieldHidden} }

// NeedsArgs reports whether a field cannot be selected without arguments,
// which leaves it out of what a caller may choose.
func NeedsArgs(f Field) bool {
	for _, a := range f.Args {
		if a.Type.Required {
			return true
		}
	}
	return false
}

// Document writes the one-operation GraphQL document that calls op with
// the arguments given, each as a typed variable. Argument names come
// from the catalogue, never from the caller's text.
func (c *Catalogue) Document(op *Operation, args map[string]any, paths []string, v *View) (string, error) {
	deep := 0
	if op.Kind == KindCommand {
		deep = 3
	}
	sel, err := c.selection(op.Type, paths, deep, v)
	if err != nil {
		return "", err
	}
	var decl, pass []string
	for _, a := range op.Args {
		if _, given := args[a.Name]; !given {
			continue
		}
		decl = append(decl, "$"+a.Name+": "+a.Type.Text)
		pass = append(pass, a.Name+": $"+a.Name)
	}
	if len(decl) != len(args) {
		known := make([]string, len(op.Args))
		for i, a := range op.Args {
			known[i] = a.Name
		}
		for name := range args {
			if !contains(known, name) {
				return "", fmt.Errorf("%s takes no argument %q; it takes: %s", op.Name, name, strings.Join(known, ", "))
			}
		}
	}
	word := "query"
	if op.Kind == KindCommand {
		word = "mutation"
	}
	var b strings.Builder
	b.WriteString(word)
	if len(decl) > 0 {
		b.WriteString("(" + strings.Join(decl, ", ") + ")")
	}
	b.WriteString(" { " + op.Name)
	if len(pass) > 0 {
		b.WriteString("(" + strings.Join(pass, ", ") + ")")
	}
	b.WriteString(sel + " }")
	return b.String(), nil
}

func contains(xs []string, x string) bool {
	for _, v := range xs {
		if v == x {
			return true
		}
	}
	return false
}

func object(v any) map[string]any { m, _ := v.(map[string]any); return m }
func list(v any) []any            { l, _ := v.([]any); return l }
func str(v any) string            { s, _ := v.(string); return s }
