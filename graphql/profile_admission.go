package graphql

import (
	"context"
	"errors"

	"github.com/graphql-go/graphql/language/ast"

	"github.com/go-apis/loom/internal/gateway"
	"github.com/go-apis/loom/opprofile"
)

// checkProfile is a ceiling even when the product replaces DefaultPolicy.
// decide is called for root gates (including the actual command behind
// runPlan), not for nested field selections. Nested fields reach product
// policy via Decision.Fields and retain the usual per-field rules.
// Check again at resolution for live leases and indirect decisions such as
// runPlan's second decision about the actual command. File and stream
// mounts, like the raw REST API, have no grantable operation name.
func checkProfile(ctx context.Context, d Decision) error {
	if !opprofile.Restricted(ctx) {
		return nil
	}
	if d.Kind == "file" || d.Kind == "stream" {
		return opprofile.Check(ctx, d.Kind, "", d.Probe)
	}
	if !d.HasAccess {
		return errors.New("access denied")
	}
	return opprofile.Check(ctx, gateway.Transport(ctx), d.Kind+":"+d.Field, d.Probe)
}

// profileAdmits checks every selected root before executing even the first
// mutation. Use schema names, not aliases. Directives don't confer authority:
// even a conditionally skipped root must be in the profile. Visit each
// fragment once per operation, including in invalid cyclic documents.
func (h *handler) profileAdmits(ctx context.Context, doc *ast.Document, opName string) bool {
	if _, ok := AccessFrom(ctx); !ok {
		return false
	}
	fragments := map[string]*ast.SelectionSet{}
	for _, def := range doc.Definitions {
		if f, ok := def.(*ast.FragmentDefinition); ok {
			fragments[f.Name.Value] = f.SelectionSet
		}
	}
	ops := operations(doc, opName)
	if len(ops) != 1 {
		return false
	}
	op := ops[0]
	kind := op.Operation
	if kind == "" {
		kind = "query"
	}
	root := h.schema.QueryType()
	if kind == "mutation" {
		root = h.schema.MutationType()
	}
	if kind != "query" && kind != "mutation" {
		root = nil
	}
	seen := map[string]bool{}
	var visit func(*ast.SelectionSet) bool
	visit = func(ss *ast.SelectionSet) bool {
		if ss == nil {
			return false
		}
		for _, sel := range ss.Selections {
			switch s := sel.(type) {
			case *ast.Field:
				// Never send an arbitrary client-supplied name to OnDeny.
				operation := ""
				if root != nil && root.Fields()[s.Name.Value] != nil {
					operation = kind + ":" + s.Name.Value
				}
				if opprofile.Check(ctx, gateway.Transport(ctx), operation, false) != nil {
					return false
				}
			case *ast.InlineFragment:
				if !visit(s.SelectionSet) {
					return false
				}
			case *ast.FragmentSpread:
				name := s.Name.Value
				if !seen[name] {
					seen[name] = true
					if !visit(fragments[name]) {
						return false
					}
				}
			default:
				return false
			}
		}
		return true
	}
	return visit(op.SelectionSet)
}
