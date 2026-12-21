package loom

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// apiAppendSeries is the bulk ingest edge: rows decode into the
// generated row type and append with identity dedup, so a retried POST
// converges (inserted reports only what was new).
func (c *Client) apiAppendSeries(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	def := c.reg.seriesDef(name)
	if def == nil {
		apiError(w, http.StatusNotFound, fmt.Sprintf("unknown series %s", name))
		return
	}
	var body struct {
		Namespace string            `json:"namespace"`
		Rows      []json.RawMessage `json:"rows"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		apiError(w, http.StatusBadRequest, err.Error())
		return
	}
	if body.Namespace == "" || len(body.Rows) == 0 {
		apiError(w, http.StatusBadRequest, "namespace and rows are required")
		return
	}
	rows := make([]SeriesRow, 0, len(body.Rows))
	for i, raw := range body.Rows {
		row := def.New()
		if err := json.Unmarshal(raw, row); err != nil {
			apiError(w, http.StatusBadRequest, fmt.Sprintf("row %d: %v", i, err))
			return
		}
		rows = append(rows, row)
	}
	inserted, err := c.AppendSeries(r.Context(), body.Namespace, rows...)
	if err != nil {
		apiError(w, http.StatusUnprocessableEntity, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"inserted": inserted, "total": len(rows)})
}

// apiRetractSeries is append's mirror: rows decode into the generated
// row type and their identity columns + time select what to delete —
// other fields are ignored. Retracting an absent row converges
// (deleted reports only what actually went away).
func (c *Client) apiRetractSeries(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	def := c.reg.seriesDef(name)
	if def == nil {
		apiError(w, http.StatusNotFound, fmt.Sprintf("unknown series %s", name))
		return
	}
	var body struct {
		Namespace string            `json:"namespace"`
		Rows      []json.RawMessage `json:"rows"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		apiError(w, http.StatusBadRequest, err.Error())
		return
	}
	if body.Namespace == "" || len(body.Rows) == 0 {
		apiError(w, http.StatusBadRequest, "namespace and rows are required")
		return
	}
	rows := make([]SeriesRow, 0, len(body.Rows))
	for i, raw := range body.Rows {
		row := def.New()
		if err := json.Unmarshal(raw, row); err != nil {
			apiError(w, http.StatusBadRequest, fmt.Sprintf("row %d: %v", i, err))
			return
		}
		rows = append(rows, row)
	}
	deleted, err := c.RetractSeries(r.Context(), body.Namespace, rows...)
	if err != nil {
		apiError(w, http.StatusUnprocessableEntity, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": deleted, "total": len(rows)})
}

func (c *Client) apiQuerySeries(w http.ResponseWriter, r *http.Request) {
	q, err := seriesQueryFromURL(r)
	if err != nil {
		apiError(w, http.StatusBadRequest, err.Error())
		return
	}
	points, err := c.QuerySeries(r.Context(), r.PathValue("name"), q)
	if err != nil {
		apiError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": orEmpty(points)})
}

func (c *Client) apiSeriesBuckets(w http.ResponseWriter, r *http.Request) {
	p := r.URL.Query()
	rq, err := seriesQueryFromURL(r)
	if err != nil {
		apiError(w, http.StatusBadRequest, err.Error())
		return
	}
	q := SeriesBucketQuery{
		Namespace:     rq.Namespace,
		AllNamespaces: rq.AllNamespaces,
		Value:         p.Get("value"),
		Bucket:        p.Get("bucket"),
		Filters:       rq.Filters,
		Since:         rq.Since,
		Until:         rq.Until,
		Limit:         rq.Limit,
	}
	if by := p.Get("by"); by != "" {
		q.By = strings.Split(by, ",")
	}
	if ps := p.Get("p"); ps != "" { // p=50,95,99.9
		for _, one := range strings.Split(ps, ",") {
			f, err := strconv.ParseFloat(strings.TrimSpace(one), 64)
			if err != nil {
				apiError(w, http.StatusBadRequest, "bad percentile "+one)
				return
			}
			q.Percentiles = append(q.Percentiles, f)
		}
	}
	buckets, err := c.QuerySeriesBuckets(r.Context(), r.PathValue("name"), q)
	if err != nil {
		apiError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": orEmpty(buckets)})
}

// seriesQueryFromURL is queryFromURL's series twin: since/until/order
// join the reserved keys, everything else is a filter.
func seriesQueryFromURL(r *http.Request) (SeriesQuery, error) {
	p := r.URL.Query()
	q := SeriesQuery{
		Namespace: p.Get("namespace"),
		Ascending: p.Get("order") == "asc",
	}
	if v := p.Get("since"); v != "" {
		t, err := time.Parse(time.RFC3339, v)
		if err != nil {
			return q, fmt.Errorf("bad since: %v", err)
		}
		q.Since = t
	}
	if v := p.Get("until"); v != "" {
		t, err := time.Parse(time.RFC3339, v)
		if err != nil {
			return q, fmt.Errorf("bad until: %v", err)
		}
		q.Until = t
	}
	if v := p.Get("limit"); v != "" {
		q.Limit, _ = strconv.Atoi(v)
	}
	if v := p.Get("offset"); v != "" {
		q.Offset, _ = strconv.Atoi(v)
	}
	for key, values := range p {
		switch key {
		case "namespace", "order", "limit", "offset", "since", "until", "bucket", "value", "by":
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
