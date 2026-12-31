package graphql

import (
	"bytes"
	"encoding/json"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	gql "github.com/graphql-go/graphql"
	"github.com/graphql-go/graphql/language/ast"

	"github.com/go-apis/loom/internal/jsondoc"
)

// --- scalars shared with the SDL contract ---

// textScalar is a scalar that is a string on the wire, and nothing else: a
// number or a list is refused with the request, before any resolver runs.
func textScalar(name, desc string) *gql.Scalar {
	return gql.NewScalar(gql.ScalarConfig{
		Name: name, Description: desc,
		Serialize: func(v any) any { return v },
		ParseValue: func(v any) any {
			switch v := v.(type) { // the last two are of an in-process caller
			case string:
				return v
			case uuid.UUID:
				return v.String()
			case time.Time:
				return v.Format(time.RFC3339Nano)
			}
			return nil
		},
		ParseLiteral: func(valueAST ast.Value) any {
			if s, ok := valueAST.(*ast.StringValue); ok {
				return s.Value
			}
			return nil
		},
	})
}

// jsonScalar is a scalar of any JSON value. A literal and a variable of the
// same value are the same to the resolver: both go through finish, which is
// given numbers as the json.Number that was written, and answers nil for a
// value it refuses.
func jsonScalar(name, desc string, finish func(any) any) *gql.Scalar {
	return gql.NewScalar(gql.ScalarConfig{
		Name: name, Description: desc,
		Serialize: func(v any) any { return v },
		ParseValue: func(v any) any {
			if v, ok := jsonValue(v); ok {
				return finish(v)
			}
			return nil
		},
		ParseLiteral: func(valueAST ast.Value) any {
			if v, ok := jsonLiteral(valueAST); ok {
				return finish(v)
			}
			return nil
		},
	})
}

// jsonValue is v as JSON has it, in maps and slices of its own. False is a
// value JSON has no word for.
func jsonValue(v any) (any, bool) {
	switch v := v.(type) {
	case nil, bool, string:
		return v, true
	case json.Number:
		return v, json.Valid([]byte(v))
	case map[string]any:
		out := make(map[string]any, len(v))
		for k, in := range v {
			held, ok := jsonValue(in)
			if !ok {
				return nil, false
			}
			out[k] = held
		}
		return out, true
	case []any:
		out := make([]any, len(v))
		for i, in := range v {
			var ok bool
			if out[i], ok = jsonValue(in); !ok {
				return nil, false
			}
		}
		return out, true
	}
	// a Go value, of an in-process caller
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, false
	}
	var out any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&out); err != nil {
		return nil, false
	}
	return jsonValue(out)
}

// jsonLiteral is jsonValue of a value written in the query. An enum's name is
// no JSON, and a variable inside a literal is not known here: give the whole
// value as a variable.
func jsonLiteral(valueAST ast.Value) (any, bool) {
	switch v := valueAST.(type) {
	case *ast.StringValue:
		return v.Value, true
	case *ast.BooleanValue:
		return v.Value, true
	case *ast.IntValue:
		return jsonValue(json.Number(v.Value))
	case *ast.FloatValue:
		return jsonValue(json.Number(v.Value))
	case *ast.EnumValue:
		return nil, isNull(v)
	case *ast.ListValue:
		out := make([]any, len(v.Values))
		for i, in := range v.Values {
			var ok bool
			if out[i], ok = jsonLiteral(in); !ok {
				return nil, false
			}
		}
		return out, true
	case *ast.ObjectValue:
		out := make(map[string]any, len(v.Fields))
		for _, f := range v.Fields {
			held, ok := jsonLiteral(f.Value)
			if !ok {
				return nil, false
			}
			out[f.Name.Value] = held
		}
		return out, true
	}
	return nil, false
}

// mapNumbers refuses a number too large or small for a float64, which is what
// a Go map reads it as: it would fail, or be zero.
func mapNumbers(v any) any {
	if !eachNumber(v, inRange) {
		return nil
	}
	return jsondoc.Numbers(v)
}

// What PostgreSQL holds of a number in jsonb, which writes it out: digits
// before the point, and after it.
const (
	maxWhole    = 131072
	maxFraction = 16383
)

// exactNumbers refuses only what the store cannot hold. An exponent is short
// to send and long to write out, so those past a float64's range may together
// add no more digits than one number has.
func exactNumbers(v any) any {
	added := 0
	if !eachNumber(v, func(n json.Number) bool {
		whole, fraction, exp, ok := jsondoc.Digits(n)
		if exp > 308 || exp < -308 {
			added += max(exp, -exp)
		}
		return ok && whole <= maxWhole && fraction <= maxFraction && added <= maxWhole
	}) {
		return nil
	}
	return v
}

func eachNumber(v any, ok func(json.Number) bool) bool {
	switch v := v.(type) {
	case map[string]any:
		for _, in := range v {
			if !eachNumber(in, ok) {
				return false
			}
		}
	case []any:
		for _, in := range v {
			if !eachNumber(in, ok) {
				return false
			}
		}
	case json.Number:
		return ok(v)
	}
	return true
}

func inRange(n json.Number) bool {
	f, err := n.Float64()
	if err != nil {
		return false
	}
	digits, _, _ := strings.Cut(strings.ToLower(n.String()), "e")
	return f != 0 || !strings.ContainsAny(digits, "123456789")
}

// coerceLong accepts what a 64-bit int is given as: a whole number, or the
// text of one. A fraction, and a number out of range, are not one.
func coerceLong(v any) any {
	switch n := v.(type) {
	case int:
		return int64(n)
	case int32:
		return int64(n)
	case int64:
		return n
	case float64:
		if n == math.Trunc(n) && n >= math.MinInt64 && n < math.MaxInt64 {
			return int64(n)
		}
	case json.Number:
		if i, err := n.Int64(); err == nil {
			return i
		}
		if f, ok := jsondoc.Float(n); ok { // 1e3, or 5.0
			return coerceLong(f)
		}
	case string:
		if i, err := strconv.ParseInt(n, 10, 64); err == nil {
			return i
		}
	}
	return nil
}

// AllNamespaces is the Namespace scalar's special value: search every
// namespace. Only callers with all-namespace (god) access may use it.
const AllNamespaces = "*"

var (
	scalarUUID = textScalar("UUID", "UUID as a string")
	scalarTime = textScalar("Time", "RFC 3339 timestamp")
	// Map reads numbers as Go does, but for a large whole number, which stays
	// whole on its way to the resolver. JSON is the one that promises it.
	// It carries schema `any` as well as `map`, so it cannot itself refuse
	// what is no object: a command's `map` field and builder.validInput do.
	scalarMap = jsonScalar("Map", "arbitrary JSON object", mapNumbers)
	// JSON carries schema `json`.
	scalarJSON = jsonScalar("JSON", "any JSON value, its numbers kept as they were written", exactNumbers)
	// Namespace types EVERY namespace argument and field. The "*"
	// convention is a runtime rule, not a type split: list queries and
	// list subscriptions accept it (with all-namespace access); single-doc
	// fields and command inputs refuse it at resolve time (parseNsID).
	scalarNamespace = textScalar("Namespace",
		`a namespace name; list fields also accept "*" for every namespace (needs all-namespace access)`)
	// Long carries schema `int` (int64): GraphQL Int is 32-bit and cent
	// totals are not.
	scalarLong = gql.NewScalar(gql.ScalarConfig{
		Name: "Long", Description: "64-bit integer as a JSON number (GraphQL Int is 32-bit)",
		Serialize:  func(v any) any { return v },
		ParseValue: coerceLong,
		ParseLiteral: func(valueAST ast.Value) any {
			if iv, ok := valueAST.(*ast.IntValue); ok {
				if n, err := strconv.ParseInt(iv.Value, 10, 64); err == nil {
					return n
				}
			}
			return nil
		},
	})

	filterOp = gql.NewEnum(gql.EnumConfig{Name: "FilterOp", Values: gql.EnumValueConfigMap{
		"EQ": {Value: ""}, "NE": {Value: "ne"}, "GT": {Value: "gt"}, "GTE": {Value: "gte"},
		"LT": {Value: "lt"}, "LTE": {Value: "lte"}, "LIKE": {Value: "like"},
	}})
	filterInput = gql.NewInputObject(gql.InputObjectConfig{Name: "FilterInput", Fields: gql.InputObjectConfigFieldMap{
		"field": {Type: gql.NewNonNull(gql.String)},
		"op":    {Type: gql.NewNonNull(filterOp)},
		"value": {Type: gql.NewNonNull(gql.String)},
	}})
	liveChangeKind = gql.NewEnum(gql.EnumConfig{Name: "LiveChangeKind", Description: "What became of a row of a followed list.", Values: gql.EnumValueConfigMap{
		"ADDED":   {Value: "ADDED", Description: "It is in the list, and was not."},
		"CHANGED": {Value: "CHANGED", Description: "It is still in the list, and something selected of it is different."},
		"REMOVED": {Value: "REMOVED", Description: "It is not in the list any more: deleted, or no longer matching."},
	}})
	dispatchResult = gql.NewObject(gql.ObjectConfig{Name: "DispatchResult", Fields: gql.Fields{
		"status": {Type: gql.NewNonNull(gql.String)},
	}})
)
