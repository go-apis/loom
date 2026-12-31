package graphql

import (
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"

	gql "github.com/graphql-go/graphql"
	"github.com/graphql-go/graphql/gqlerrors"
	"github.com/graphql-go/graphql/language/ast"
	"github.com/graphql-go/graphql/language/visitor"
)

// graphql-go reads a variable of one of GraphQL's own scalars loosely: a list
// given for a String is the text "[a b]", 1.9 for an Int is 1, and any text
// for a Boolean is true. The same values written in the query are refused. So
// a request's variables are checked here first, by the rules a literal is
// held to, and so is Long, for an error that names the argument. Every other
// type checks its own (scalars.go).

// variables is a request's variables for the operation it runs, each value of
// a built-in scalar the Go value graphql-go knows. The error is a caller's:
// nothing has run.
func (h *handler) variables(query, opName string, given map[string]any) (map[string]any, error) {
	if len(given) == 0 {
		return given, nil
	}
	doc := parseQuery(query)
	if doc == nil {
		return given, nil // the executor reports syntax errors
	}
	ops := operations(doc, opName)
	if len(ops) != 1 {
		return given, nil // and which operation it cannot tell
	}
	out := make(map[string]any, len(given))
	for name, v := range given {
		out[name] = v
	}
	for _, def := range ops[0].VariableDefinitions {
		if def == nil || def.Variable == nil || def.Variable.Name == nil {
			continue
		}
		name := def.Variable.Name.Value
		t := h.inputNamed(def.Type)
		if t == nil || given[name] == nil {
			continue // graphql-go refuses it, or takes the default
		}
		v, problems := strict(t, given[name])
		if len(problems) > 0 {
			raw, _ := json.Marshal(given[name])
			return nil, gqlerrors.NewError(fmt.Sprintf("Variable \"$%s\" got invalid value %s%s.\n%s", name, raw, usedFor(doc, ops[0])[name], strings.Join(problems, "\n")),
				[]ast.Node{def}, "", nil, []int{}, nil)
		}
		out[name] = v
	}
	return out, nil
}

// usedFor says which arguments op gives each of its variables to, as a
// message has it: ` for argument "input.amount"`, for a field of an input
// object.
func usedFor(doc *ast.Document, op *ast.OperationDefinition) map[string]string {
	frags := map[string]*ast.FragmentDefinition{}
	for _, def := range doc.Definitions {
		if f, ok := def.(*ast.FragmentDefinition); ok {
			frags[f.Name.Value] = f
		}
	}
	places, told := map[string][]string{}, map[[2]string]bool{}
	var within func(place string, v ast.Value)
	within = func(place string, v ast.Value) {
		switch v := v.(type) {
		case *ast.Variable:
			if at := [2]string{v.Name.Value, place}; !told[at] {
				told[at] = true
				places[v.Name.Value] = append(places[v.Name.Value], strconv.Quote(place))
			}
		case *ast.ListValue:
			for _, in := range v.Values {
				within(place, in)
			}
		case *ast.ObjectValue:
			for _, f := range v.Fields {
				within(place+"."+f.Name.Value, f.Value)
			}
		}
	}
	var walk func(ast.Node)
	walk = func(node ast.Node) {
		visitor.Visit(node, &visitor.VisitorOptions{Enter: func(p visitor.VisitFuncParams) (string, any) {
			switch node := p.Node.(type) {
			case *ast.Argument:
				within(node.Name.Value, node.Value)
			case *ast.FragmentSpread:
				if f := frags[node.Name.Value]; f != nil {
					delete(frags, node.Name.Value) // once is enough
					walk(f)
				}
			}
			return visitor.ActionNoChange, nil
		}}, nil)
	}
	walk(op)
	out := make(map[string]string, len(places))
	for name, of := range places {
		if out[name] = " for argument " + of[0]; len(of) > 1 {
			out[name] = " for arguments " + strings.Join(of, ", ")
		}
	}
	return out
}

// inputNamed is the type a variable is declared as, nil when the schema has
// no such input.
func (h *handler) inputNamed(t ast.Type) gql.Input {
	switch t := t.(type) {
	case *ast.NonNull:
		return h.inputNamed(t.Type) // null is graphql-go's to refuse
	case *ast.List:
		if of := h.inputNamed(t.Type); of != nil {
			return gql.NewList(of)
		}
	case *ast.Named:
		if t.Name != nil {
			in, _ := h.schema.Type(t.Name.Value).(gql.Input)
			return in
		}
	}
	return nil
}

// strict is v as a value of t, or what is wrong with it. It leaves to
// graphql-go what that refuses by itself: null, an unknown field.
func strict(t gql.Type, v any) (any, []string) {
	if v == nil {
		return nil, nil
	}
	switch t := t.(type) {
	case *gql.NonNull:
		return strict(t.OfType, v)
	case *gql.List:
		list := reflect.ValueOf(v)
		if list.Kind() != reflect.Slice {
			return strict(t.OfType, v) // a list of one
		}
		out, problems := make([]any, list.Len()), []string(nil)
		for i := range out {
			in, wrong := strict(t.OfType, list.Index(i).Interface())
			for _, w := range wrong {
				problems = append(problems, fmt.Sprintf("In element #%d: %s", i+1, w))
			}
			out[i] = in
		}
		return out, problems
	case *gql.InputObject:
		given, ok := v.(map[string]any)
		if !ok {
			return v, nil
		}
		fields := t.Fields()
		out, problems := make(map[string]any, len(given)), []string(nil)
		for _, name := range slices.Sorted(maps.Keys(given)) {
			out[name] = given[name]
			f := fields[name]
			if f == nil {
				continue
			}
			in, wrong := strict(f.Type, given[name])
			for _, w := range wrong {
				problems = append(problems, fmt.Sprintf("In field %q: %s", name, w))
			}
			out[name] = in
		}
		return out, problems
	case *gql.Scalar:
		var ok bool
		out := v
		switch t {
		case gql.String, gql.ID:
			out, ok = text(v)
		case gql.Boolean:
			_, ok = v.(bool)
		case gql.Int:
			out, ok = int32Of(v)
		case gql.Float:
			out, ok = floatOf(v)
		case scalarLong:
			out = coerceLong(v)
			ok = out != nil
		default:
			return v, nil
		}
		if !ok {
			raw, _ := json.Marshal(v)
			return nil, []string{fmt.Sprintf("Expected type %q, found %s.", t.Name(), raw)}
		}
		return out, nil
	}
	return v, nil
}

// text takes a string, and an in-process caller's own string type. A number
// decoded as json.Number is one by its Go kind, and no text.
func text(v any) (any, bool) {
	switch v := v.(type) {
	case string:
		return v, true
	case json.Number:
		return nil, false
	}
	if s := reflect.ValueOf(v); s.Kind() == reflect.String {
		return s.String(), true
	}
	return nil, false
}

func int32Of(v any) (any, bool) {
	if _, isText := v.(string); isText { // Long takes text, Int never did as a literal
		return nil, false
	}
	n, ok := coerceLong(v).(int64)
	if !ok || n < math.MinInt32 || n > math.MaxInt32 {
		return nil, false
	}
	return int(n), true
}

func floatOf(v any) (any, bool) {
	switch v := v.(type) {
	case json.Number:
		f, err := strconv.ParseFloat(v.String(), 64)
		return f, err == nil
	case float64:
		return v, !math.IsNaN(v) && !math.IsInf(v, 0)
	case float32:
		return float64(v), true
	case int, int32, int64:
		return float64(reflect.ValueOf(v).Int()), true
	}
	return nil, false
}
