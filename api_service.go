package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/google/uuid"
)

// newCommand is an empty command of the type named, nil for one the service
// does not declare.
func (c *Client) newCommand(name string) Command {
	if _, def := c.reg.aggregateForCommand(name); def != nil {
		return def.New()
	}
	if _, def := c.reg.recordForCommand(name); def != nil {
		return def.New()
	}
	if len(c.reg.Settings) > 0 {
		return newSettingCommand(name)
	}
	return nil
}

func (c *Client) apiDispatch(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	cmd := c.newCommand(name)
	if cmd == nil {
		apiError(w, http.StatusNotFound, fmt.Sprintf("unknown command %s", name))
		return
	}
	var raw json.RawMessage
	err := json.NewDecoder(r.Body).Decode(&raw)
	if err == nil {
		err = decodeCommandBody(raw, cmd)
	}
	if err != nil {
		apiError(w, http.StatusBadRequest, "bad command body: "+err.Error())
		return
	}
	if ns, _ := cmd.CommandTarget(); ns == "" {
		apiError(w, http.StatusBadRequest, "command needs a namespace")
		return
	}

	ctx := WithMeta(r.Context(), Metadata{
		CorrelationID: r.Header.Get("X-Correlation-Id"),
		Actor:         r.Header.Get("X-Actor"),
	})
	done := map[string]any{"status": "ok"}
	switch s := cmd.(type) {
	case *SettingUpdate:
		done["revision"], err = c.dispatchSetting(ctx, s.Name, s)
	case *SettingReset:
		done["revision"], err = c.dispatchSetting(ctx, s.Name, s)
	default:
		err = c.Dispatch(ctx, cmd)
	}
	var conflict *ConflictError
	switch {
	case err == nil:
		writeJSON(w, http.StatusAccepted, done)
	case errors.As(err, &conflict), errors.Is(err, ErrSettingConflict):
		apiError(w, http.StatusConflict, err.Error())
	default:
		apiError(w, http.StatusUnprocessableEntity, err.Error())
	}
}

func (c *Client) apiList(query func(ctx context.Context, name string, q Query) ([]Row, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		q, err := queryFromURL(r)
		if err != nil {
			apiError(w, http.StatusBadRequest, err.Error())
			return
		}
		rows, err := query(r.Context(), r.PathValue("name"), q)
		if err != nil {
			apiError(w, http.StatusBadRequest, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"items": orEmpty(rows)})
	}
}

func (c *Client) apiGetEntity(w http.ResponseWriter, r *http.Request) {
	c.apiGetDoc(w, r, func(ns string, id uuid.UUID) (any, error) {
		state, err := c.Entity(r.Context(), r.PathValue("name"), ns, id)
		if state == nil {
			return nil, err
		}
		return state, err
	})
}

func (c *Client) apiGetRecord(w http.ResponseWriter, r *http.Request) {
	c.apiGetDoc(w, r, func(ns string, id uuid.UUID) (any, error) {
		name := r.PathValue("name")
		state, err := c.Record(r.Context(), name, ns, id)
		if err != nil || state == nil {
			return state, err
		}
		if def := c.reg.recordDef(name); def != nil {
			return RedactSecrets(state, def.StateSecret), nil
		}
		return state, nil
	})
}

func (c *Client) apiGetDoc(w http.ResponseWriter, r *http.Request, load func(ns string, id uuid.UUID) (any, error)) {
	ns := r.URL.Query().Get("namespace")
	if ns == "" {
		apiError(w, http.StatusBadRequest, "namespace is required")
		return
	}
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		apiError(w, http.StatusBadRequest, "bad id")
		return
	}
	doc, err := load(ns, id)
	if err != nil {
		apiError(w, http.StatusBadRequest, err.Error())
		return
	}
	if doc == nil {
		apiError(w, http.StatusNotFound, "not found")
		return
	}
	writeJSON(w, http.StatusOK, doc)
}

func (c *Client) apiGetAggregate(w http.ResponseWriter, r *http.Request) {
	ns := r.URL.Query().Get("namespace")
	if ns == "" {
		apiError(w, http.StatusBadRequest, "namespace is required")
		return
	}
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		apiError(w, http.StatusBadRequest, "bad id")
		return
	}
	name := r.PathValue("name")
	state, version, err := c.Load(r.Context(), name, ns, id)
	if err != nil {
		apiError(w, http.StatusBadRequest, err.Error())
		return
	}
	if version == 0 {
		apiError(w, http.StatusNotFound, "not found")
		return
	}
	var out any = state
	if def := c.reg.aggregateDef(name); def != nil {
		out = RedactSecrets(state, def.StateSecret)
	}
	writeJSON(w, http.StatusOK, map[string]any{"version": version, "state": out})
}

// apiEventTypes reads each ?type of a log request; a blank one filters nothing.
func apiEventTypes(p url.Values) []string {
	var types []string
	for _, t := range p["type"] {
		if t != "" {
			types = append(types, t)
		}
	}
	return types
}

func (c *Client) apiEvents(w http.ResponseWriter, r *http.Request) {
	p := r.URL.Query()
	q := LogQuery{
		Namespace:     p.Get("namespace"),
		Types:         apiEventTypes(p),
		AggregateType: p.Get("aggregate_type"),
		AggregateID:   p.Get("aggregate_id"),
		CorrelationID: p.Get("correlation_id"),
		Ascending:     p.Get("order") == "asc",
	}
	if v := p.Get("after_seq"); v != "" {
		q.AfterSeq, _ = strconv.ParseInt(v, 10, 64)
	}
	if v := p.Get("before_seq"); v != "" {
		q.BeforeSeq, _ = strconv.ParseInt(v, 10, 64)
	}
	if v := p.Get("since"); v != "" {
		q.Since, _ = time.Parse(time.RFC3339, v)
	}
	if v := p.Get("until"); v != "" {
		q.Until, _ = time.Parse(time.RFC3339, v)
	}
	if v := p.Get("limit"); v != "" {
		q.Limit, _ = strconv.Atoi(v)
	}
	entries, err := c.QueryLog(r.Context(), q)
	if err != nil {
		apiError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": orEmpty(entries)})
}

func (c *Client) apiEventStats(w http.ResponseWriter, r *http.Request) {
	var since time.Time
	if v := r.URL.Query().Get("since"); v != "" {
		since, _ = time.Parse(time.RFC3339, v)
	}
	stats, err := c.LogStats(r.Context(), since)
	if err != nil {
		apiError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"counts": stats})
}
