package graphql

import (
	"mime"
	"net/http"
	"strconv"
	"strings"

	"github.com/graphql-go/graphql/language/ast"
)

// The operation picks the transport: a subscription is streamed and
// everything else is answered as JSON. Accept only says whether the caller
// can read it, so a caller that cannot is refused before anything runs.

const (
	mediaStream = "text/event-stream"
	mediaJSON   = "application/json"
)

// streams reports whether the request is a subscription, to be streamed, or
// refuses one the caller cannot be answered on.
func streams(r *http.Request, query, opName string) (bool, int, *codedError) {
	doc := parseQuery(query)
	if doc == nil {
		return false, 0, nil // the executor reports syntax errors
	}
	ops := operations(doc, opName)
	if len(ops) != 1 {
		return false, 0, nil // and which operation it cannot tell
	}
	if ops[0].Operation != ast.OperationTypeSubscription {
		if !accepts(r, mediaJSON) {
			return false, http.StatusNotAcceptable, &codedError{NotAcceptable, "a " + ops[0].Operation + " is answered as " + mediaJSON + ", which the Accept header leaves out"}
		}
		return false, 0, nil
	}
	if !accepts(r, mediaStream) {
		return false, http.StatusNotAcceptable, &codedError{NotAcceptable, "a subscription is answered as " + mediaStream + ", which the Accept header leaves out"}
	}
	if len(rootFields(doc, ops[0])) > 1 {
		// graphql-go would follow one of them and drop the others
		return false, http.StatusBadRequest, &codedError{SubscriptionUnsupported, "a subscription follows one field: open one for each"}
	}
	return true, 0, nil
}

// accepts reads the Accept header for one media type, always sent as UTF-8.
// The most specific range that names it decides, and q=0 refuses it. A range
// asking for another charset, or for any other parameter, names something
// the gateway does not send. No header accepts all.
func accepts(r *http.Request, media string) bool {
	header := strings.Join(r.Header.Values("Accept"), ",")
	if strings.TrimSpace(header) == "" {
		return true
	}
	family, _, _ := strings.Cut(media, "/")
	best, ok := -1, false
	for _, part := range strings.Split(header, ",") {
		rng, params, err := mime.ParseMediaType(part)
		if err != nil {
			continue
		}
		specific := 0
		switch rng {
		case media:
			specific = 4
		case family + "/*":
			specific = 2
		case "*/*":
		default:
			continue
		}
		q := 1.0
		if v, err := strconv.ParseFloat(params["q"], 64); err == nil {
			q = v
		}
		delete(params, "q")
		if charset, ok := params["charset"]; ok && strings.EqualFold(charset, "utf-8") {
			delete(params, "charset")
			specific++
		}
		if len(params) > 0 {
			continue
		}
		if specific > best || (specific == best && q > 0) {
			best, ok = specific, q > 0
		}
	}
	return ok
}

// rootFields is the response names an operation selects at its root,
// through fragments.
func rootFields(doc *ast.Document, op *ast.OperationDefinition) map[string]bool {
	frags := map[string]*ast.FragmentDefinition{}
	for _, def := range doc.Definitions {
		if f, ok := def.(*ast.FragmentDefinition); ok && f.Name != nil {
			frags[f.Name.Value] = f
		}
	}
	names, seen := map[string]bool{}, map[string]bool{}
	var walk func(ss *ast.SelectionSet)
	walk = func(ss *ast.SelectionSet) {
		if ss == nil {
			return
		}
		for _, sel := range ss.Selections {
			switch s := sel.(type) {
			case *ast.Field:
				if s.Alias != nil {
					names[s.Alias.Value] = true
				} else if s.Name != nil {
					names[s.Name.Value] = true
				}
			case *ast.InlineFragment:
				walk(s.SelectionSet)
			case *ast.FragmentSpread:
				if s.Name == nil || seen[s.Name.Value] {
					continue
				}
				seen[s.Name.Value] = true
				if f := frags[s.Name.Value]; f != nil {
					walk(f.SelectionSet)
				}
			}
		}
	}
	walk(op.SelectionSet)
	return names
}
