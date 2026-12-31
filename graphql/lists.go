package graphql

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	gql "github.com/graphql-go/graphql"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/jsondoc"
)

func listArgs() gql.FieldConfigArgument {
	return gql.FieldConfigArgument{
		"namespace": {Type: gql.NewNonNull(scalarNamespace)},
		"where":     {Type: gql.NewList(gql.NewNonNull(filterInput)), Description: "Comparisons a row must all pass."},
		"order":     {Type: gql.String, Description: "The column to order by, in snake case, with - before it for descending. The last updated first when left out."},
		"limit":     {Type: gql.Int, Description: "The most rows in one page."},
		// the page after a row: that row's `cursor`, as an earlier page
		// of the same list (same order and filters) gave it (ADR 0014)
		"after": {Type: gql.String, Description: "Page past a row: the `cursor` of the last row of the previous page of this same list (same order and filters)."},
	}
}

// encodeCursor is a row's page boundary as the gateway hands it out:
// opaque to the caller, and only good for the list and order it came
// from.
func encodeCursor(c loom.Cursor) string {
	parts := []any{c.Value, c.Null, c.ID}
	if c.Namespace != "" {
		parts = append(parts, c.Namespace)
	}
	raw, _ := json.Marshal(parts)
	return base64.RawURLEncoding.EncodeToString(raw)
}

func decodeCursor(s string) (*loom.Cursor, error) {
	raw, err := base64.RawURLEncoding.DecodeString(s)
	var parts []any
	if err == nil {
		err = json.Unmarshal(raw, &parts)
	}
	// one given out before the namespace was kept has three parts
	if err != nil || len(parts) != 3 && len(parts) != 4 {
		return nil, fmt.Errorf("after: not a cursor this gateway gave out — pass a row's `cursor` as it was returned")
	}
	value, _ := parts[0].(string)
	null, _ := parts[1].(bool)
	id, _ := parts[2].(string)
	if id == "" {
		return nil, fmt.Errorf("after: not a cursor this gateway gave out — pass a row's `cursor` as it was returned")
	}
	var namespace string
	if len(parts) == 4 {
		if namespace, _ = parts[3].(string); namespace == "" {
			return nil, fmt.Errorf("after: not a cursor this gateway gave out — pass a row's `cursor` as it was returned")
		}
	}
	return &loom.Cursor{Value: value, Null: null, ID: id, Namespace: namespace}, nil
}

// pageQuery is a list's query: queryFromArgs, from its page boundary on.
func pageQuery(p gql.ResolveParams, g gate) (loom.Query, error) {
	q, err := queryFromArgs(p, g)
	if after, ok := p.Args["after"].(string); err == nil && ok && after != "" {
		q.After, err = decodeCursor(after)
	}
	return q, err
}

// queryFromArgs authorizes a read of many rows and is the query its
// arguments ask for. `after` is the caller's: what it means differs.
func queryFromArgs(p gql.ResolveParams, g gate) (loom.Query, error) {
	args := p.Args
	ns := fmt.Sprint(args["namespace"])
	rows, err := decideRows(p.Context, Decision{Kind: opKind(p), Field: p.Info.FieldName, Namespace: ns, Args: args, Fields: selectedFields(p), Roles: g.roles, Rules: g.rules, List: true}, g)
	if err != nil {
		return loom.Query{}, err
	}
	ns = listNamespace(ns)
	q := loom.Query{Namespace: ns, AllNamespaces: ns == ""}
	// what the caller is held to comes before anything it asked for: its
	// filters are tested, its order and page made, among these rows only
	q.Where = append(rows.where, listRules(p.Context, g.rules)...)
	if order, ok := args["order"].(string); ok {
		// ordering by a field it is not shown would read the field back
		// through the order of the rows
		if err := orderShown(p.Context, strings.TrimPrefix(order, "-"), g.fields); err != nil {
			return loom.Query{}, err
		}
		q.OrderBy = order
	}
	if limit, ok := args["limit"].(int); ok {
		q.Limit = limit
	}
	if where, ok := args["where"].([]any); ok {
		for _, w := range where {
			f, _ := w.(map[string]any)
			if f == nil {
				continue
			}
			// and filtering by one, a comparison at a time
			shown, err := filterShown(p.Context, fmt.Sprint(f["field"]), g.fields)
			if err != nil {
				return loom.Query{}, err
			}
			q.Where = append(q.Where, shown...)
			q.Filters = append(q.Filters, loom.Filter{
				Field: fmt.Sprint(f["field"]),
				Op:    fmt.Sprint(f["op"]),
				Value: fmt.Sprint(f["value"]),
			})
		}
	}
	return q, nil
}

// rowDocs renders a list's rows. Each carries its cursor for the order
// the list was read in: what `after` takes to read the page past it.
func rowDocs(rows []loom.Row, orderBy string) []map[string]any {
	out := make([]map[string]any, 0, len(rows))
	for _, r := range rows {
		doc, err := jsondoc.DecodeExact(r.Data)
		if err != nil {
			doc = map[string]any{}
		}
		doc["id"] = r.ID
		doc["namespace"] = r.Namespace
		if r.Version > 0 {
			doc[versionKey] = r.Version
		}
		doc["updatedAt"] = r.UpdatedAt.Format(time.RFC3339Nano)
		if c, err := r.Cursor(orderBy); err == nil {
			doc["cursor"] = encodeCursor(c)
		}
		out = append(out, doc)
	}
	return out
}

// withOrderField keeps the order column among the fields a narrowed
// read fetches: a row's cursor is built from its value.
func withOrderField(fields []string, orderBy string) []string {
	field := strings.TrimPrefix(orderBy, "-")
	if fields == nil || field == "" || field == "updated_at" {
		return fields
	}
	for _, f := range fields {
		if f == field {
			return fields
		}
	}
	return append(fields, field)
}

func docList(obj *gql.Object, g gate, query func(ctx context.Context, q loom.Query) ([]loom.Row, error), narrow func([]string) []string) *gql.Field {
	return &gql.Field{
		Type: gql.NewNonNull(gql.NewList(gql.NewNonNull(obj))),
		Args: listArgs(),
		Resolve: func(p gql.ResolveParams) (any, error) {
			q, err := pageQuery(p, g)
			if err != nil {
				return nil, err
			}
			asked := listFields(p)
			ruled := g.rowFields(p.Context, asked)
			q.Fields = ruled.fetch(withOrderField(narrow(asked), q.OrderBy))
			rows, err := query(p.Context, q)
			if err != nil {
				return nil, err
			}
			docs := rowDocs(rows, q.OrderBy)
			return docs, ruled.mark(p.Context, docs)
		},
	}
}
