package loom

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
)

// queryFromURL turns query params into a Query: reserved keys aside, every
// param is a filter — `status=shipped`, `total_cents.gte=1000`. Paging
// past a page is a cursor (ADR 0014), not an offset: after_id (plus
// after_value, or after_null=1 for a NULL order-column boundary) comes
// from the previous page's last Row's own Cursor.
func queryFromURL(r *http.Request) (Query, error) {
	p := r.URL.Query()
	q := Query{
		Namespace: p.Get("namespace"),
		OrderBy:   p.Get("order"),
	}
	if v := p.Get("limit"); v != "" {
		q.Limit, _ = strconv.Atoi(v)
	}
	if id := p.Get("after_id"); id != "" {
		q.After = &Cursor{ID: id, Value: p.Get("after_value"), Null: p.Get("after_null") == "1"}
	}
	for key, values := range p {
		switch key {
		case "namespace", "order", "limit", "after_id", "after_value", "after_null":
			continue
		}
		if len(values) == 0 {
			continue
		}
		field, op := key, ""
		if i := strings.LastIndex(key, "."); i > 0 {
			field, op = key[:i], key[i+1:]
		}
		q.Filters = append(q.Filters, Filter{Field: field, Op: op, Value: values[0]})
	}
	return q, nil
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func apiError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

// apiEnter is enter for a handler that makes more than one call that writes, so
// that Close cannot come between them.
func (c *Client) apiEnter(w http.ResponseWriter, r *http.Request, name string) (_ *http.Request, leave func(), ok bool) {
	ctx, leave, err := c.enter(r.Context(), name)
	if err != nil {
		apiError(w, http.StatusServiceUnavailable, err.Error())
		return r, nil, false
	}
	return r.WithContext(ctx), leave, true
}

func orEmpty[T any](in []T) []T {
	if in == nil {
		return []T{}
	}
	return in
}
