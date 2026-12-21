package graphql

import (
	"strconv"

	gql "github.com/graphql-go/graphql"
	"github.com/graphql-go/graphql/language/ast"
)

// --- scalars shared with the SDL contract ---

func passthrough(name, desc string) *gql.Scalar {
	return gql.NewScalar(gql.ScalarConfig{
		Name: name, Description: desc,
		Serialize:  func(v any) any { return v },
		ParseValue: func(v any) any { return v },
		ParseLiteral: func(valueAST ast.Value) any {
			return valueAST.GetValue()
		},
	})
}

// coerceLong accepts what JSON transports actually deliver for 64-bit
// ints: numbers (float64 from encoding/json), native ints, or strings.
func coerceLong(v any) any {
	switch n := v.(type) {
	case int:
		return int64(n)
	case int64:
		return n
	case float64:
		return int64(n)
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
	scalarUUID = passthrough("UUID", "UUID as a string")
	scalarTime = passthrough("Time", "RFC 3339 timestamp")
	scalarMap  = passthrough("Map", "arbitrary JSON object")
	// Namespace types EVERY namespace argument and field. The "*"
	// convention is a runtime rule, not a type split: list queries and
	// list subscriptions accept it (with all-namespace access); single-doc
	// fields and command inputs refuse it at resolve time (parseNsID).
	scalarNamespace = passthrough("Namespace",
		`a namespace name; list fields also accept "*" for every namespace (needs all-namespace access)`)
	// Long carries schema `int` (int64): GraphQL Int is 32-bit and cent
	// totals are not. Real coercion (not passthrough) so inline literals
	// in queries parse to int64.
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
	dispatchResult = gql.NewObject(gql.ObjectConfig{Name: "DispatchResult", Fields: gql.Fields{
		"status": {Type: gql.NewNonNull(gql.String)},
	}})
)
