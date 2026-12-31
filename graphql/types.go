package graphql

import (
	"fmt"
	"net/url"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	gql "github.com/graphql-go/graphql"

	"github.com/go-apis/loom"
)

// The schema shapes come from the generated state and command structs,
// reflected once at boot (dispatch stays reflection-free — this is
// boundary-surface construction, like JSON marshaling). Field names are
// the json (snake) tags rendered camelCase, exactly as `loom graphql`
// emits them; values resolve out of snake-keyed document maps.

var (
	uuidType    = reflect.TypeOf(uuid.UUID{})
	timeType    = reflect.TypeOf(time.Time{})
	cmdBaseType = reflect.TypeOf(loom.CommandBase{})
	fileRefType = reflect.TypeOf(loom.FileRef{})
	jsonType    = reflect.TypeOf(loom.JSON{})
)

type fieldInfo struct {
	snake    string
	camel    string
	t        reflect.Type
	nullable bool
}

func structFields(t reflect.Type) ([]fieldInfo, error) {
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t.Kind() != reflect.Struct {
		return nil, fmt.Errorf("graphql: %s is not a struct", t)
	}
	var out []fieldInfo
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if f.Anonymous && f.Type == cmdBaseType {
			continue // aggregateId + namespace are declared explicitly
		}
		tag := strings.Split(f.Tag.Get("json"), ",")[0]
		if tag == "-" || tag == "" {
			continue
		}
		ft, nullable := f.Type, false
		if ft.Kind() == reflect.Pointer {
			ft, nullable = ft.Elem(), true
		}
		out = append(out, fieldInfo{snake: tag, camel: camel(tag), t: ft, nullable: nullable})
	}
	return out, nil
}

func camel(snake string) string {
	parts := strings.Split(snake, "_")
	out := parts[0]
	for _, p := range parts[1:] {
		if p == "" {
			continue
		}
		out += strings.ToUpper(p[:1]) + p[1:]
	}
	return out
}

// camelToSnake is camel's inverse: it maps a GraphQL field name (camelCase,
// exactly as `loom graphql` emits it) back to the json (snake) field name
// loom stores, e.g. "dueDate" -> "due_date".
func camelToSnake(name string) string {
	var out strings.Builder
	for _, r := range name {
		if r >= 'A' && r <= 'Z' {
			out.WriteByte('_')
			out.WriteRune(r - 'A' + 'a')
			continue
		}
		out.WriteRune(r)
	}
	return out.String()
}

// objectFor builds (or verifies) the named top-level type for a state
// struct, with row identity fields added.
func (b *builder) objectFor(name string, sample any) (*gql.Object, error) {
	fields, err := structFields(reflect.TypeOf(sample))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	sig := signature(fields)
	if existing, ok := b.types[name]; ok {
		if strings.Join(existing.fields, ",") != strings.Join(sig, ",") {
			return nil, fmt.Errorf("graphql: two services declare type %s with different fields — rename one side", name)
		}
		return existing.obj, nil
	}
	gqlFields := gql.Fields{
		"id":        {Type: scalarUUID, Resolve: mapField("id")},
		"namespace": {Type: scalarNamespace, Resolve: mapField("namespace")},
		"updatedAt": {Type: scalarTime, Resolve: mapField("updatedAt")},
		// set on the rows of a list: what the list's `after` takes
		"cursor": {Type: gql.String, Resolve: mapField("cursor"), Description: "In a list, this row's place in it: pass it as the list's `after` to read the page past this row. Null outside a list."},
	}
	for _, f := range fields {
		out, err := b.outputType(f.t)
		if err != nil {
			return nil, fmt.Errorf("%s.%s: %w", name, f.snake, err)
		}
		// Row fields stay nullable regardless of Go pointer-ness: the
		// SDL contract (`loom graphql`) declares entity/state fields
		// nullable (the DSL has no `!` in state or entity blocks), and a
		// column added by migration is NULL for rows written before it
		// existed — a NonNull here made those rows unreadable.
		gqlFields[f.camel] = &gql.Field{Type: out, Description: b.docs[name+"."+f.snake],
			Resolve: guarded(ruledField{b.fieldRows[name], name, f.snake}, f.camel, b.fieldRules[name][f.snake], valueField(f.snake, out))}
	}
	obj := gql.NewObject(gql.ObjectConfig{Name: name, Fields: gqlFields, Description: b.docs[name]})
	b.types[name] = &typeEntry{obj: obj, fields: sig}
	return obj, nil
}

// versionKey is where a document keeps its stream version: no state field
// can be named this, so an aggregate with a "version" of its own keeps it.
const versionKey = "@version"

// versionField adds the stream version to an aggregate's type and returns
// the field's name: version, or the first of aggregateVersion,
// aggregateVersion2, ... that neither the state nor a join has taken.
func (b *builder) versionField(name string) string {
	e := b.types[name]
	if e.version != "" {
		return e.version // two services composing the same aggregate type
	}
	state := e.obj.Fields()
	taken := func(f string) bool { return state[f] != nil || b.joinFields[[2]string{name, f}] }
	f := "version"
	for n := 1; taken(f); n++ {
		f = "aggregateVersion"
		if n > 1 {
			f += strconv.Itoa(n)
		}
	}
	e.version = f
	e.obj.AddFieldConfig(f, &gql.Field{Type: scalarLong, Resolve: mapField(versionKey),
		Description: "The version of the aggregate's stream this state was folded to: the two always belong together."})
	return f
}

func signature(fields []fieldInfo) []string {
	out := make([]string, 0, len(fields))
	for _, f := range fields {
		out = append(out, f.snake)
	}
	return out
}

func mapField(key string) gql.FieldResolveFn {
	return func(p gql.ResolveParams) (any, error) {
		src, _ := p.Source.(map[string]any)
		if src == nil {
			return nil, nil
		}
		return src[key], nil
	}
}

// valueField is mapField for a stored value served as out: a nil slice is
// null in the stored JSON, and where out does not allow null it is an
// empty list. A NonNull null would cost the caller the object around it.
func valueField(key string, out gql.Output) gql.FieldResolveFn {
	read := mapField(key)
	if !hasRequiredList(out) {
		return read
	}
	return func(p gql.ResolveParams) (any, error) {
		v, err := read(p)
		return fillLists(out, v), err
	}
}

// hasRequiredList reports whether a NonNull list is anywhere in t.
func hasRequiredList(t gql.Type) bool {
	switch t := t.(type) {
	case *gql.NonNull:
		if _, isList := t.OfType.(*gql.List); isList {
			return true
		}
	case *gql.List:
		return hasRequiredList(t.OfType)
	}
	return false
}

// fillLists returns v, a value of type t, with an empty list for each nil
// that stands where t has a NonNull list. It never writes to v.
func fillLists(t gql.Type, v any) any {
	if nn, ok := t.(*gql.NonNull); ok {
		t = nn.OfType
		if _, isList := t.(*gql.List); isList && v == nil {
			return []any{}
		}
	}
	list, isList := t.(*gql.List)
	items, _ := v.([]any)
	if !isList || items == nil || !hasRequiredList(list.OfType) {
		return v
	}
	out := make([]any, len(items))
	for i, item := range items {
		out[i] = fillLists(list.OfType, item)
	}
	return out
}

// outputType maps a Go type to a GraphQL output, registering nested
// object types (named payload types like Address) on the way.
func (b *builder) outputType(t reflect.Type) (gql.Output, error) {
	switch {
	case t == uuidType:
		return scalarUUID, nil
	case t == timeType:
		return scalarTime, nil
	case t == fileRefType:
		return b.fileRefObject()
	case t == jsonType:
		return scalarJSON, nil
	}
	switch t.Kind() {
	case reflect.String:
		// generated enums are named string types; resolve by type name
		if t.Name() != "string" {
			if e, ok := b.enums[t.Name()]; ok {
				return e, nil
			}
		}
		return gql.String, nil
	case reflect.Int, reflect.Int32, reflect.Int64:
		// schema int is int64: Long, matching the emitted SDL
		return scalarLong, nil
	case reflect.Float32, reflect.Float64:
		return gql.Float, nil
	case reflect.Bool:
		return gql.Boolean, nil
	case reflect.Map, reflect.Interface:
		return scalarMap, nil
	case reflect.Slice:
		if t.Elem().Kind() == reflect.Uint8 {
			// schema `bytes` ([]byte): base64 on the wire, like JSON
			return gql.String, nil
		}
		inner := t.Elem()
		if inner.Kind() == reflect.Pointer {
			inner = inner.Elem()
		}
		out, err := b.outputType(inner)
		if err != nil {
			return nil, err
		}
		return gql.NewList(gql.NewNonNull(out)), nil
	case reflect.Pointer:
		return b.outputType(t.Elem())
	case reflect.Struct:
		return b.nestedObject(t)
	default:
		return nil, fmt.Errorf("unsupported type %s", t)
	}
}

// nestedObject builds a named payload type (no identity fields).
func (b *builder) nestedObject(t reflect.Type) (*gql.Object, error) {
	name := t.Name()
	fields, err := structFields(t)
	if err != nil {
		return nil, err
	}
	sig := signature(fields)
	if existing, ok := b.types[name]; ok {
		if strings.Join(existing.fields, ",") != strings.Join(sig, ",") {
			return nil, fmt.Errorf("graphql: two services declare type %s with different fields — rename one side", name)
		}
		return existing.obj, nil
	}
	gqlFields := gql.Fields{}
	if b.reads.pages[name] {
		gqlFields["cursor"] = &gql.Field{Type: gql.String, Resolve: mapField("cursor"), Description: "In a page, this row's place in it: pass it as the read's `after` to read the page past this row."}
	}
	for _, f := range fields {
		out, err := b.outputType(f.t)
		if err != nil {
			return nil, err
		}
		if !b.optional(name, f) {
			out = gql.NewNonNull(out)
		}
		gqlFields[f.camel] = &gql.Field{Type: out, Resolve: valueField(f.snake, out), Description: b.docs[name+"."+f.snake]}
	}
	obj := gql.NewObject(gql.ObjectConfig{Name: name, Fields: gqlFields, Description: b.docs[name]})
	b.types[name] = &typeEntry{obj: obj, fields: sig}
	return obj, nil
}

// fileRefObject builds (once) the FileRef type `file` schema fields
// resolve to. It is hand-shaped rather than reflected so size rides the
// Long scalar — GraphQL Int is 32-bit and files are not.
func (b *builder) fileRefObject() (*gql.Object, error) {
	if e, ok := b.types["FileRef"]; ok {
		return e.obj, nil
	}
	obj := gql.NewObject(gql.ObjectConfig{Name: "FileRef", Fields: gql.Fields{
		"id":          {Type: gql.NewNonNull(scalarUUID), Resolve: mapField("id")},
		"key":         {Type: gql.NewNonNull(gql.String), Resolve: mapField("key")},
		"name":        {Type: gql.String, Resolve: mapField("name")},
		"contentType": {Type: gql.String, Resolve: mapField("content_type")},
		"size":        {Type: gql.NewNonNull(scalarLong), Resolve: mapField("size")},
		// where to fetch the bytes, relative to the gateway host (the
		// Files handler). Opaque to clients — a signed-URL upgrade later
		// changes what this returns, not who calls it.
		"downloadUrl": {Type: gql.NewNonNull(gql.String), Resolve: func(p gql.ResolveParams) (any, error) {
			src, _ := p.Source.(map[string]any)
			if src == nil {
				return nil, nil
			}
			key, _ := src["key"].(string)
			return "/files?key=" + url.QueryEscape(key), nil
		}},
	}})
	b.types["FileRef"] = &typeEntry{obj: obj, fields: []string{"content_type", "download_url", "id", "key", "name", "size"}}
	return obj, nil
}

func (b *builder) fileRefInput() (gql.Input, converter, error) {
	conv := structConv(map[string]fieldConv{
		"id":          {snake: "id", conv: identity},
		"key":         {snake: "key", conv: identity},
		"name":        {snake: "name", conv: identity},
		"contentType": {snake: "content_type", conv: identity},
		"size":        {snake: "size", conv: identity},
	})
	if existing, ok := b.inputs["FileRefInput"]; ok {
		return existing, conv, nil
	}
	input := gql.NewInputObject(gql.InputObjectConfig{Name: "FileRefInput", Fields: gql.InputObjectConfigFieldMap{
		"id":          {Type: gql.NewNonNull(scalarUUID)},
		"key":         {Type: gql.NewNonNull(gql.String)},
		"name":        {Type: gql.String},
		"contentType": {Type: gql.String},
		"size":        {Type: gql.NewNonNull(scalarLong)},
	}})
	b.inputs["FileRefInput"] = input
	b.named("FileRefInput", input, conv)
	return input, conv, nil
}

// --- inputs ---

// converter rewrites a GraphQL argument map (camel keys) into the json
// shape commands unmarshal from (snake keys), recursing into nested
// inputs but never into Map-scalar values, whose keys belong to the user.
type converter func(any) any

// namedInput is an input object and its converter.
type namedInput struct {
	input gql.Input
	conv  converter
}

// named keeps an input object for the Fields whose Args name it.
func (b *builder) named(name string, input gql.Input, conv converter) {
	if b.inputConvs == nil {
		b.inputConvs = map[string]namedInput{}
	}
	b.inputConvs[name] = namedInput{input, conv}
}

// requiresEnum notes that an input object needs an enum its type has nullable.
func (b *builder) requiresEnum(input, field string) {
	if b.requiredEnums == nil {
		b.requiredEnums = map[string][]string{}
	}
	if !slices.Contains(b.requiredEnums[input], field) {
		b.requiredEnums[input] = append(b.requiredEnums[input], field)
	}
}

// holdsMaps notes which fields of an input object are a schema `map`.
func (b *builder) holdsMaps(input string, fields []fieldInfo) {
	for _, f := range fields {
		t := f.t
		for t.Kind() == reflect.Slice || t.Kind() == reflect.Pointer {
			t = t.Elem()
		}
		if t.Kind() != reflect.Map {
			continue
		}
		if b.mapFields == nil {
			b.mapFields = map[string][]string{}
		}
		b.mapFields[input] = append(b.mapFields[input], f.camel)
	}
}

func (b *builder) commandInput(name string, cmd loom.Command, required []string, g gate, server ...string) (gql.Input, converter, error) {
	fields, err := structFields(reflect.TypeOf(cmd))
	if err != nil {
		return nil, nil, fmt.Errorf("%s: %w", name, err)
	}
	requiredSet := map[string]bool{}
	for _, r := range required {
		requiredSet[r] = true
	}
	cfg := gql.InputObjectConfigFieldMap{
		"aggregateId": {Type: gql.NewNonNull(scalarUUID)},
		"namespace":   {Type: gql.NewNonNull(scalarNamespace)},
	}
	convs := map[string]fieldConv{
		"aggregateId": {snake: "aggregate_id", conv: identity},
		"namespace":   {snake: "namespace", conv: identity},
	}
	if g.key != nil {
		cfg["aggregateId"] = &gql.InputObjectFieldConfig{Type: scalarUUID, Description: "The id. Give this, or key; a new " + g.typ + " takes its id."}
		cfg["key"] = &gql.InputObjectFieldConfig{Type: g.key.input, Description: "The key of a " + g.typ + " there is, in place of its id. Given both, they must name the same one."}
	}
	for _, f := range fields {
		if slices.Contains(server, f.snake) {
			continue // no client supplies it: giving it is an unknown field
		}
		if g.key != nil && f.camel == "key" {
			return nil, nil, fmt.Errorf("%s.key: %s declares @key, and its commands take the natural key under that name", name, g.typ)
		}
		in, conv, err := b.inputType(f.t)
		if err != nil {
			return nil, nil, fmt.Errorf("%s.%s: %w", name, f.snake, err)
		}
		// NonNull follows the SCHEMA's required list, matching the
		// emitted SDL — Go value-ness can't tell optional from required.
		// Enum fields stay nullable either way (ADR 0004): their zero
		// value means "unset". validInput refuses a required one left
		// unset, and so does the generated Validate() at dispatch.
		if _, isEnum := in.(*gql.Enum); requiredSet[f.snake] && !isEnum {
			in = gql.NewNonNull(in)
		} else if requiredSet[f.snake] && !f.nullable {
			b.requiresEnum(name+"Input", f.camel)
		}
		cfg[f.camel] = &gql.InputObjectFieldConfig{Type: in, Description: b.docs[name+"."+f.snake]}
		convs[f.camel] = fieldConv{snake: f.snake, conv: conv}
	}
	input := gql.NewInputObject(gql.InputObjectConfig{Name: name + "Input", Fields: cfg, Description: b.docs[name]})
	conv := structConv(convs)
	b.named(name+"Input", input, conv)
	b.holdsMaps(name+"Input", fields)
	return input, conv, nil
}

type fieldConv struct {
	snake string
	conv  converter
}

func identity(v any) any { return v }

func structConv(fields map[string]fieldConv) converter {
	return func(v any) any {
		src, _ := v.(map[string]any)
		if src == nil {
			return v
		}
		out := make(map[string]any, len(src))
		for camelKey, val := range src {
			if fc, ok := fields[camelKey]; ok {
				out[fc.snake] = fc.conv(val)
			} else {
				out[camelKey] = val
			}
		}
		return out
	}
}

func listConv(inner converter) converter {
	return func(v any) any {
		src, _ := v.([]any)
		if src == nil {
			return v
		}
		out := make([]any, len(src))
		for i, item := range src {
			out[i] = inner(item)
		}
		return out
	}
}

func (b *builder) inputType(t reflect.Type) (gql.Input, converter, error) {
	switch {
	case t == uuidType:
		return scalarUUID, identity, nil
	case t == timeType:
		return scalarTime, identity, nil
	case t == fileRefType:
		return b.fileRefInput()
	case t == jsonType:
		return scalarJSON, identity, nil
	}
	switch t.Kind() {
	case reflect.String:
		if t.Name() != "string" {
			if e, ok := b.enums[t.Name()]; ok {
				return e, identity, nil
			}
		}
		return gql.String, identity, nil
	case reflect.Int, reflect.Int32, reflect.Int64:
		return scalarLong, identity, nil
	case reflect.Float32, reflect.Float64:
		return gql.Float, identity, nil
	case reflect.Bool:
		return gql.Boolean, identity, nil
	case reflect.Map, reflect.Interface:
		return scalarMap, identity, nil // user keys pass through untouched
	case reflect.Slice:
		if t.Elem().Kind() == reflect.Uint8 {
			// schema `bytes` ([]byte): base64 strings in, like JSON
			return gql.String, identity, nil
		}
		inner := t.Elem()
		if inner.Kind() == reflect.Pointer {
			inner = inner.Elem()
		}
		in, conv, err := b.inputType(inner)
		if err != nil {
			return nil, nil, err
		}
		return gql.NewList(gql.NewNonNull(in)), listConv(conv), nil
	case reflect.Pointer:
		return b.inputType(t.Elem())
	case reflect.Struct:
		return b.nestedInput(t)
	default:
		return nil, nil, fmt.Errorf("unsupported input type %s", t)
	}
}

func (b *builder) nestedInput(t reflect.Type) (gql.Input, converter, error) {
	name := t.Name() + "Input"
	fields, err := structFields(t)
	if err != nil {
		return nil, nil, err
	}
	// A registry generated with Types says which fields the schema
	// requires; without an entry (a hand-written struct, or a registry
	// generated before Types existed) Go pointer-ness decides, as before.
	required, fromSchema := b.typeRequired[t.Name()]
	convs := map[string]fieldConv{}
	cfg := gql.InputObjectConfigFieldMap{}
	for _, f := range fields {
		in, conv, err := b.inputType(f.t)
		if err != nil {
			return nil, nil, err
		}
		if fromSchema {
			// NonNull follows the SCHEMA's required list, matching the
			// emitted SDL — Go value-ness can't tell `[T]?` from `[T]`.
			// Enum fields stay nullable either way (ADR 0004): their
			// zero value means "unset". validInput refuses a required
			// one left unset, and so does the generated Validate() of a
			// command at dispatch.
			if _, isEnum := in.(*gql.Enum); required[f.snake] && !isEnum {
				in = gql.NewNonNull(in)
			} else if required[f.snake] && !f.nullable {
				b.requiresEnum(name, f.camel)
			}
		} else if !f.nullable {
			in = gql.NewNonNull(in)
		}
		cfg[f.camel] = &gql.InputObjectFieldConfig{Type: in, Description: b.docs[t.Name()+"."+f.snake]}
		convs[f.camel] = fieldConv{snake: f.snake, conv: conv}
	}
	if existing, ok := b.inputs[name]; ok {
		return existing, structConv(convs), nil
	}
	input := gql.NewInputObject(gql.InputObjectConfig{Name: name, Fields: cfg, Description: b.docs[t.Name()]})
	b.inputs[name] = input
	b.named(name, input, structConv(convs))
	b.holdsMaps(name, fields)
	return input, structConv(convs), nil
}
