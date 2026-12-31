package graphql

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"sort"
	"strings"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/gateway"
)

// OpenAPIOptions says what a document cannot learn from the gateway.
type OpenAPIOptions struct {
	Title   string // "API" when empty
	Version string // of the API: "1.0.0" when empty
	// Server is where the REST handler is mounted: https://example.com/api,
	// or /api. Empty names no server.
	Server string
	// GraphQL is where the gateway is mounted, which is where its
	// subscriptions are opened. "/graphql" when empty.
	GraphQL string
	// For writes the document for one kind of caller: what it could never run
	// and the fields never shown to it are left out, as Auth would have it
	// with this Access. Nil writes everything served, and marks what is not
	// for everyone with who it is for.
	For *Access
}

// OpenAPI is the OpenAPI 3.1 document of a handler REST returned, as JSON:
//
//	api, err := graphql.REST(gateway, graphql.Internal("reindexParcel"))
//	doc, err := graphql.OpenAPI(api, graphql.OpenAPIOptions{Title: "Parcels", Server: "/api"})
//
// It is written from the operations that handler routes by, so it has a path
// for each one served and none for what is not: the gateway's administration
// and what Internal named. The same gateway gives the same bytes.
//
// Who may do what is in extensions, on an operation, on a stream and on a
// field shown to some callers only:
//
//	x-loom-roles     the caller holds one of these roles in the namespace
//	x-loom-allow     and one of these rules holds; `when` says it in short, as
//	                 a refusal does, and the rest has each condition whole
//	x-loom-also      and the same of each of these (an upload's other commands,
//	                 a declared read's own)
//
// These are what the schema declares: Config.Policy may ask for more, or less.
// x-loom-settings lists the settings the services declare. x-loom-streams
// lists the subscriptions, which are no paths here: they are opened over
// GraphQL, and answer as server-sent events.
//
// `loom openapi` is another document, of a service's own private routes.
func OpenAPI(restHandler http.Handler, opts OpenAPIOptions) ([]byte, error) {
	s, ok := restHandler.(*rest)
	if !ok {
		return nil, fmt.Errorf("graphql: OpenAPI takes the handler REST returned")
	}
	if opts.Title == "" {
		opts.Title = "API"
	}
	if opts.Version == "" {
		opts.Version = "1.0.0"
	}
	if opts.GraphQL == "" {
		opts.GraphQL = "/graphql"
	}
	w := &openAPIWriter{rest: &rest{h: s.h, cat: inOrder(s.cat)}, access: opts.For, schemas: map[string]any{}}
	doc, err := w.document(opts)
	if err != nil {
		return nil, err
	}
	return json.MarshalIndent(doc, "", "  ")
}

// inOrder is a catalogue with its fields and arguments sorted:
// introspection gives them in no fixed order.
func inOrder(cat *gateway.Catalogue) *gateway.Catalogue {
	var sorted func([]gateway.Field) []gateway.Field
	sorted = func(fields []gateway.Field) []gateway.Field {
		fields = slices.Clone(fields)
		sort.Slice(fields, func(i, j int) bool { return fields[i].Name < fields[j].Name })
		for i := range fields {
			fields[i].Args = sorted(fields[i].Args)
		}
		return fields
	}
	out := &gateway.Catalogue{Ops: map[string]*gateway.Operation{}, Types: map[string]*gateway.TypeDef{}, Streams: map[string]gateway.Field{}}
	for name, op := range cat.Ops {
		o := *op
		o.Args = sorted(op.Args)
		out.Ops[name] = &o
	}
	for name, td := range cat.Types {
		t := *td
		t.Fields, t.Values = sorted(td.Fields), slices.Sorted(slices.Values(td.Values))
		out.Types[name] = &t
	}
	for name, f := range cat.Streams {
		f.Args = sorted(f.Args)
		out.Streams[name] = f
	}
	return out
}

type openAPIWriter struct {
	*rest
	access  *Access
	schemas map[string]any // components, of the types reached so far
}

// errorSchema is no name a GraphQL type can have.
const errorSchema = "loom.Error"

// The operations of the settings and of the approvals (settings.go,
// approvals.go), and their tags.
var openAPITags = map[string]string{
	"settings": "settings", "settingHistory": "settings", "setSetting": "settings", "resetSetting": "settings",
	"approval": "approvals", "approvals": "approvals", "answerApproval": "approvals",
}

func (w *openAPIWriter) document(opts OpenAPIOptions) (map[string]any, error) {
	paths, tags := map[string]any{}, map[string]string{}
	for name, op := range w.cat.Ops {
		if !w.offered(name, w.h.gates[name]) {
			continue
		}
		tag := openAPITags[name]
		switch {
		case tag == "settings":
			tags[tag] = w.settingsDoc()
		case tag == "approvals":
			tags[tag] = approvalObject.Description()
		case op.Kind == gateway.KindRead:
			tag = "reads"
			tags[tag] = "What callers read."
		default:
			tag = "commands"
			tags[tag] = "What callers change."
		}
		if op.Kind == gateway.KindCommand {
			paths["/"+name] = map[string]any{"post": w.command(op, tag)}
			continue
		}
		paths["/"+name] = withHead(w.read(op, tag, false))
		if argOf(op, "id") != nil {
			paths["/"+name+"/{id}"] = withHead(w.read(op, tag, true))
		}
	}
	streams, err := w.streams(opts.GraphQL)
	if err != nil {
		return nil, err
	}

	w.schemas[errorSchema] = map[string]any{
		"type": "object", "required": []string{"message"},
		"properties": map[string]any{
			"message":    map[string]any{"type": "string"},
			"path":       map[string]any{"type": "array", "items": map[string]any{}, "description": "Where in the answer it went wrong."},
			"extensions": map[string]any{"type": "object", "description": "What a program reads: `code`, `retryAfter`, or what the service adds."},
		},
	}
	doc := map[string]any{
		"openapi":    "3.1.0",
		"info":       map[string]any{"title": opts.Title, "version": opts.Version},
		"paths":      paths,
		"components": map[string]any{"schemas": w.schemas, "responses": refusals()},
	}
	if opts.Server != "" {
		doc["servers"] = []any{map[string]any{"url": opts.Server}}
	}
	list := []any{}
	for _, tag := range sortedNames(tags) {
		list = append(list, map[string]any{"name": tag, "description": tags[tag]})
	}
	doc["tags"] = list
	if _, ok := tags["settings"]; ok {
		doc["x-loom-settings"] = w.settings()
	}
	if len(streams) > 0 {
		doc["x-loom-streams"] = streams
	}
	return doc, nil
}

// offered reports whether the document's caller could ever run a root field.
func (w *openAPIWriter) offered(name string, g rootGate) bool {
	return w.access == nil || w.h.passes(w.ctx(), *w.access, name, g)
}

func (w *openAPIWriter) ctx() context.Context {
	if w.access == nil {
		return context.Background()
	}
	return WithAccess(context.Background(), *w.access)
}

// operation is what a read and a command have in common.
func (w *openAPIWriter) operation(op *gateway.Operation, id, tag string, refused ...string) map[string]any {
	answer := map[string]any{
		"type": "object", "required": []string{"data"},
		"properties": map[string]any{
			"data":   w.ref(op.Type.Text, true),
			"hidden": map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "description": "The fields left out as hidden from the caller, each with when it is shown."},
			"errors": map[string]any{"type": "array", "items": schemaRef(errorSchema), "description": "What went wrong inside data that is otherwise whole, as a field hidden on some rows."},
		},
	}
	responses := map[string]any{"200": map[string]any{"description": "The answer.", "content": jsonContent(answer)}}
	for _, status := range append(refused, "400", "401", "403", "429") {
		responses[status] = map[string]any{"$ref": "#/components/responses/" + refusalNames[status]}
	}
	out := map[string]any{"operationId": id, "tags": []string{tag}, "description": docOf(op.Field, op.Kind), "responses": responses}
	addGate(out, w.h.gates[op.Name])
	return out
}

func docOf(f gateway.Field, kind string) string {
	if f.Doc != "" {
		return f.Doc
	}
	return fmt.Sprintf("The %s %s.", f.Name, kind)
}

func (w *openAPIWriter) read(op *gateway.Operation, tag string, byID bool) map[string]any {
	id, refused := op.Name, []string{}
	if argOf(op, "id") != nil {
		refused = append(refused, "404")
	}
	if w.h.gates[op.Name].expires {
		refused = append(refused, "410")
	}
	if byID {
		id += ".byId" // no GraphQL name has a dot
	}
	out := w.operation(op, id, tag, refused...)
	params := []any{}
	for _, arg := range op.Args {
		if byID && arg.Name == "key" && takesKey(op) {
			continue // the path has said which one
		}
		p := w.queryParam(arg)
		if byID && arg.Name == "id" {
			p["in"], p["required"] = "path", true
		}
		params = append(params, p)
	}
	if where := argOf(op, "where"); where != nil && where.Type.Name == filterInput.Name() {
		params = append(params, map[string]any{
			// not `filter=`: each property is a parameter of its own
			"name": "filter", "in": "query", "style": "form", "explode": true,
			"schema":      map[string]any{"type": "object", "additionalProperties": map[string]any{"type": "string"}},
			"description": "Any other parameter filters by the column it names, in snake case: `field=value`, or `field.eq`, `.ne`, `.gt`, `.gte`, `.lt`, `.lte` or `.like`. A filter by a field hidden from the caller is refused.",
		})
	}
	if argOf(op, "fields") == nil {
		params = w.withFields(params, op, "every plain one")
	}
	if len(params) > 0 {
		out["parameters"] = params
	}
	return out
}

// withHead is a read's path: its GET, and the HEAD served beside it, which
// answers the same with no body.
func withHead(get map[string]any) map[string]any {
	head, responses := maps.Clone(get), map[string]any{}
	for status := range get["responses"].(map[string]any) {
		said := "The answer, without its body."
		if name, refused := refusalNames[status]; refused {
			said = refusalDocs[name]
		}
		responses[status] = map[string]any{"description": said}
	}
	head["operationId"], head["responses"] = get["operationId"].(string)+".head", responses
	return map[string]any{"get": get, "head": head}
}

func (w *openAPIWriter) command(op *gateway.Operation, tag string) map[string]any {
	out := w.operation(op, op.Name, tag, "409", "422")
	params := []any{map[string]any{"name": IdempotencyHeader, "in": "header", "schema": map[string]any{"type": "string"},
		"description": "A key of the caller's naming this one request. Sent again under the same key, a command does not run twice: it answers status `duplicate`."}}
	out["parameters"] = w.withFields(params, op, "all of them")
	if len(op.Args) == 0 {
		return out
	}
	if input, alone := w.soleInput(op); alone {
		out["requestBody"] = map[string]any{"required": input.Type.Required, "content": jsonContent(w.ref(input.Type.Text, false))}
		return out
	}
	body := w.object(op.Args, false, nil)
	out["requestBody"] = map[string]any{"required": body["required"] != nil, "content": jsonContent(body)}
	return out
}

func (w *openAPIWriter) withFields(params []any, op *gateway.Operation, otherwise string) []any {
	if w.cat.Leaf(op.Type) {
		return params
	}
	return append(params, map[string]any{
		"name": "fields", "in": "query", "style": "form", "explode": false,
		"schema":      map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
		"description": "The fields to answer with, dotted for nested ones (`lines.sku`). Without it, " + otherwise + ". One hidden from the caller is refused.",
	})
}

// queryParam is a read's argument as rest.argument takes it.
func (w *openAPIWriter) queryParam(arg gateway.Field) map[string]any {
	out := map[string]any{"name": arg.Name, "in": "query"}
	if arg.Type.Required {
		out["required"] = true
	}
	if arg.Doc != "" {
		out["description"] = arg.Doc
	}
	schema := w.ref(arg.Type.Text, false)
	switch {
	case w.kindOf(arg) == "INPUT_OBJECT", (arg.Type.Name == scalarMap.Name() || arg.Type.Name == scalarJSON.Name()) && !arg.Type.List:
		out["content"] = jsonContent(schema)
	case arg.Type.List:
		out["schema"], out["style"], out["explode"] = schema, "form", true
	default:
		out["schema"] = schema
	}
	return out
}

// object is the schema of a set of fields. What a caller is answered has
// only the fields asked for, so it requires none; typ's rules say which of
// them are not for everyone.
func (w *openAPIWriter) object(fields []gateway.Field, answered bool, td *gateway.TypeDef) map[string]any {
	props := map[string]any{}
	var required []string
	var rules map[string][]loom.Rule
	var hidden map[string]string
	if answered {
		rules = map[string][]loom.Rule{}
		for snake, r := range w.h.fieldRules[td.Name] {
			rules[camel(snake)] = r
		}
		if w.access != nil {
			hidden = w.h.Hidden(w.ctx(), td.Name)
		}
	}
	for _, f := range fields {
		if answered && gateway.NeedsArgs(f) || hidden[f.Name] != "" {
			continue // not to be had over REST, or not by this caller
		}
		p, said := w.ref(f.Type.Text, answered), f.Doc
		if r := rules[f.Name]; len(r) > 0 {
			p["x-loom-allow"] = ruleDocs(r)
			said = strings.TrimSpace(said + " Shown when " + shownWhen(r) + ".")
		}
		if said != "" {
			p["description"] = said
		}
		props[f.Name] = p
		if f.Type.Required && !answered {
			required = append(required, f.Name)
		}
	}
	out := map[string]any{"type": "object", "properties": props}
	if !answered {
		out["additionalProperties"] = false
	}
	if len(required) > 0 {
		out["required"] = required
	}
	if td != nil && td.Doc != "" {
		out["description"] = td.Doc
	}
	return out
}

// ref is the schema of a type reference as GraphQL writes it: "[Line!]!".
// What is answered can be null where the type says so.
func (w *openAPIWriter) ref(text string, answered bool) map[string]any {
	text, required := strings.CutSuffix(text, "!")
	null := answered && !required
	if inner, ok := strings.CutPrefix(text, "["); ok {
		return typed("array", null, map[string]any{"items": w.ref(strings.TrimSuffix(inner, "]"), answered)})
	}
	td := w.cat.Types[text]
	if td == nil {
		return map[string]any{}
	}
	switch td.Kind {
	case "ENUM", "INPUT_OBJECT", "OBJECT":
		if _, seen := w.schemas[td.Name]; !seen {
			w.schemas[td.Name] = nil // before its fields, which may refer to it
			if td.Kind == "ENUM" {
				def := map[string]any{"type": "string", "enum": td.Values}
				if td.Doc != "" {
					def["description"] = td.Doc
				}
				w.schemas[td.Name] = def
			} else {
				w.schemas[td.Name] = w.object(td.Fields, td.Kind == "OBJECT", td)
			}
		}
		if null {
			return map[string]any{"anyOf": []any{schemaRef(td.Name), map[string]any{"type": "null"}}}
		}
		return schemaRef(td.Name)
	}
	switch td.Name {
	case "Int":
		return typed("integer", null, map[string]any{"format": "int32"})
	case "Long":
		return typed("integer", null, map[string]any{"format": "int64"})
	case "Float":
		return typed("number", null, map[string]any{"format": "double"})
	case "Boolean":
		return typed("boolean", null, nil)
	case "UUID":
		return typed("string", null, map[string]any{"format": "uuid"})
	case "Time":
		return typed("string", null, map[string]any{"format": "date-time"})
	case "String", "ID", "Namespace":
		return typed("string", null, nil)
	}
	return map[string]any{} // Map and JSON: any JSON
}

func typed(typ string, null bool, more map[string]any) map[string]any {
	out := map[string]any{"type": typ}
	if null {
		out["type"] = []string{typ, "null"}
	}
	for k, v := range more {
		out[k] = v
	}
	return out
}

func schemaRef(name string) map[string]any {
	return map[string]any{"$ref": "#/components/schemas/" + name}
}

func jsonContent(schema map[string]any) map[string]any {
	return map[string]any{mediaJSON: map[string]any{"schema": schema}}
}

// refusalNames is the statuses REST refuses with, by their response's name.
var refusalNames = map[string]string{"400": "BadRequest", "401": "Unauthenticated", "403": "Forbidden", "404": "NotFound", "409": "Conflict", "410": "Expired", "422": "Rejected", "429": "Throttled"}

var refusalDocs = map[string]string{
	"BadRequest":      "The request is wrong.",
	"Unauthenticated": "No usable credentials.",
	"Forbidden":       "The caller may not: by its role, a rule, a policy or the approval's own terms.",
	"NotFound":        "There is none.",
	"Conflict":        "The write lost a race. Read again before another try.",
	"Expired":         "The cursor is older than what the read keeps. The extensions' `restart` is the cursor to go on from.",
	"Rejected":        "The command rejected.",
	"Throttled":       "Too many requests, or open streams, for this caller.",
}

func refusals() map[string]any {
	out := map[string]any{}
	for name, said := range refusalDocs {
		out[name] = map[string]any{"description": said, "content": jsonContent(map[string]any{
			"type": "object", "required": []string{"errors"},
			"properties": map[string]any{"errors": map[string]any{"type": "array", "items": schemaRef(errorSchema)}},
		})}
	}
	out["Throttled"].(map[string]any)["headers"] = map[string]any{"Retry-After": map[string]any{"schema": map[string]any{"type": "integer"}, "description": "Seconds to wait, where that is known."}}
	return out
}

// addGate puts what the schema asks of a caller on what it asks it for.
func addGate(to map[string]any, g rootGate) {
	put := func(to map[string]any, g gate) {
		if len(g.roles) > 0 {
			to["x-loom-roles"] = g.roles
		}
		if len(g.rules) > 0 {
			to["x-loom-allow"] = ruleDocs(g.rules)
		}
	}
	put(to, g.gate)
	also := []any{}
	for _, other := range g.also {
		o := map[string]any{}
		put(o, other)
		also = append(also, o)
	}
	if len(also) > 0 {
		to["x-loom-also"] = also
	}
}

// ruleDocs is rules as the schema declares them, of which one must hold.
func ruleDocs(rules []loom.Rule) []any {
	out := make([]any, len(rules))
	for i, r := range rules {
		d := map[string]any{"when": sayRule(r)}
		if len(r.Caller) > 0 {
			d["caller"] = r.Caller
		}
		if len(r.CallerIn) > 0 {
			d["callerIn"] = r.CallerIn
		}
		if len(r.Own) > 0 {
			d["own"] = r.Own
		}
		var where []any
		for _, c := range r.Where {
			where = append(where, conditionDoc(c))
		}
		if len(where) > 0 {
			d["where"] = where
		}
		out[i] = d
	}
	return out
}

// conditionDoc is a condition whole. Of a related row that is its entity, the
// fields of it that equal this row's (`on`, its own field first), and what else
// it must satisfy (`where`).
func conditionDoc(c loom.Condition) map[string]any {
	d := map[string]any{}
	if c.Not {
		d["not"] = true
	}
	if c.Related != nil {
		d["related"], d["on"] = c.Related.Entity, c.Related.On
		var where []any
		for _, c := range c.Related.Where {
			where = append(where, conditionDoc(c))
		}
		if len(where) > 0 {
			d["where"] = where
		}
		return d
	}
	d["field"], d["op"] = c.Field, cmp.Or(c.Op, loom.OpEq)
	if len(c.Values) > 0 {
		d["values"] = c.Values
	}
	if c.Attr != "" {
		d["callerAttr"] = c.Attr
	}
	if c.List != "" {
		d["callerList"] = c.List
	}
	return d
}

func (w *openAPIWriter) settings() []any {
	out := []any{}
	for _, s := range w.h.settings {
		d := map[string]any{"service": s.service, "name": s.def.Name, "type": s.def.Type, "default": s.def.Default}
		if len(s.def.Values) > 0 {
			d["values"] = s.def.Values
		}
		if s.def.Doc != "" {
			d["description"] = s.def.Doc
		}
		out = append(out, d)
	}
	return out
}

// settingsDoc is the settings for a reader, whose tools show no extension.
func (w *openAPIWriter) settingsDoc() string {
	var b strings.Builder
	b.WriteString("Values the services' behaviour reads and a person may change while they run:\n")
	for _, s := range w.h.settings {
		typ := s.def.Type
		if len(s.def.Values) > 0 {
			typ = strings.Join(s.def.Values, ", ")
		}
		fmt.Fprintf(&b, "\n- `%s` of %s (%s; %s by default)", s.def.Name, s.service, typ, jsonText(s.def.Default))
		if s.def.Doc != "" {
			b.WriteString(": " + s.def.Doc)
		}
	}
	return b.String()
}

// streams is the subscriptions, each with a document that opens it.
func (w *openAPIWriter) streams(endpoint string) ([]any, error) {
	// what is hidden from some is not asked for: a field refused is an error
	// in every result, and a stream with one does not complete
	plain := &gateway.View{Hidden: func(typ string) map[string]string {
		out := map[string]string{}
		for snake, rules := range w.h.fieldRules[typ] {
			out[camel(snake)] = shownWhen(rules)
		}
		return out
	}}
	var out []any
	for _, name := range sortedNames(w.cat.Streams) {
		f, g := w.cat.Streams[name], w.h.subGates[name]
		if !w.offered(name, g) {
			continue
		}
		args := map[string]any{}
		for _, a := range f.Args {
			args[a.Name] = nil
		}
		var paths []string
		if w.h.pagedSubs[name] {
			paths = []string{"page", "more", "rows"}
		}
		query, err := w.cat.Document(&gateway.Operation{Kind: gateway.KindRead, Field: f}, args, paths, plain)
		if err != nil {
			return nil, err
		}
		d := map[string]any{
			"name":        name,
			"description": docOf(f, "subscription"),
			"url":         endpoint,
			"method":      "POST",
			"accept":      mediaStream,
			"query":       "subscription" + strings.TrimPrefix(query, "query"),
			"variables":   w.object(f.Args, false, nil),
			"events": map[string]any{
				"next":     map[string]any{"description": "A result, its payload at data." + name + ".", "payload": w.ref(f.Type.Text, true)},
				"complete": map[string]any{"description": "Everything was delivered and there will be no more. A stream that ends without it failed, as the last next says."},
			},
		}
		addGate(d, g)
		out = append(out, d)
	}
	return out, nil
}
