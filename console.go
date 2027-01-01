package loom

import (
	_ "embed"
	"encoding/json"
	"net/http"
	"strconv"
	"time"

	"github.com/google/uuid"
)

// The console is the ops UI every service carries: mount HTTPHandler and
// /console renders Overview, Design (the schema as the registry sees it,
// including reaction dispatch contracts), Events (log browser), and
// Issues (dead letters with redrive and dismiss, the dismissed ones, waiting reactions with their reason,
// in-doubt effects with resolve,
// runner lag, overdue timers) and Performance (throughput, fold duration
// and lag history with per-runner drill-down, perf.go), Resources (held
// attempts, resource_report.go), Ledgers (balances, pending transfers and
// overdrawn accounts, api_ledger.go), and Retention
// (archive previews and stream restores). It is a single
// embedded page speaking to the sibling JSON endpoints — no build step,
// no external assets.

//go:embed console.html
var consoleHTML []byte

func (c *Client) apiConsole(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(consoleHTML)
}

// --- /registry: the Design tab's data ---

type registryDoc struct {
	Service     string           `json:"service"`
	Namespaces  []string         `json:"namespaces"`
	Aggregates  []registryAgg    `json:"aggregates"`
	Records     []registryAgg    `json:"records"`
	Events      []registryEvent  `json:"events"`
	Policies    []registryReact  `json:"policies"`
	Processes   []registryReact  `json:"processes"`
	Projections []registryProj   `json:"projections"`
	Series      []registrySeries `json:"series,omitempty"`
	Uploads     []registryUpload `json:"uploads,omitempty"`
	Ledgers     []registryLedger `json:"ledgers,omitempty"`
}

type registryLedger struct {
	Name  string `json:"name"`
	Unit  string `json:"unit,omitempty"` // empty if each transfer says its own
	Scale int    `json:"scale"`
}

type registrySeries struct {
	Name  string   `json:"name"`
	Table string   `json:"table"`
	Time  string   `json:"time"`
	Dims  []string `json:"dims"`
	Keys  []string `json:"keys,omitempty"`
}

type registryUpload struct {
	Name       string `json:"name"`
	Owner      string `json:"owner"`
	OnStarted  string `json:"on_started,omitempty"`
	OnUploaded string `json:"on_uploaded"`
}

type registryAgg struct {
	Name     string        `json:"name"`
	Snapshot int           `json:"snapshot,omitempty"`
	PII      []string      `json:"pii,omitempty"`
	Commands []registryCmd `json:"commands"`
}

type registryCmd struct {
	Name  string   `json:"name"`
	Emits []string `json:"emits"`
}

type registryEvent struct {
	Name    string   `json:"name"`
	Version int      `json:"version"`
	Publish bool     `json:"publish"`
	Service string   `json:"service,omitempty"` // set = consumed foreign event
	PII     []string `json:"pii,omitempty"`
}

type registryReact struct {
	Name    string        `json:"name"`
	Subs    []registrySub `json:"subs"`
	Effects []string      `json:"effects,omitempty"`
}

type registrySub struct {
	Event      string   `json:"event"`
	Dispatches []string `json:"dispatches,omitempty"`
}

type registryProj struct {
	Name   string   `json:"name"`
	Entity string   `json:"entity"`
	Events []string `json:"events"`
	PII    []string `json:"pii,omitempty"`
}

func (c *Client) apiRegistry(w http.ResponseWriter, r *http.Request) {
	doc := registryDoc{Service: c.reg.Service, Namespaces: []string{}}
	for _, l := range c.reg.Ledgers {
		shown := registryLedger{Name: l.Name, Scale: l.Scale}
		if !l.UnitPerTransfer {
			shown.Unit = l.Unit
		}
		doc.Ledgers = append(doc.Ledgers, shown)
	}
	rows, err := c.db.Query(r.Context(), `
		SELECT DISTINCT namespace FROM loom_events WHERE service=$1 ORDER BY namespace LIMIT 100`, c.reg.Service)
	if err == nil {
		for rows.Next() {
			var ns string
			if rows.Scan(&ns) == nil {
				doc.Namespaces = append(doc.Namespaces, ns)
			}
		}
		rows.Close()
	}
	for _, a := range c.reg.Aggregates {
		agg := registryAgg{Name: a.Name, Snapshot: a.SnapshotEvery, PII: a.StatePII}
		for _, cmd := range a.Commands {
			agg.Commands = append(agg.Commands, registryCmd{Name: cmd.Name, Emits: cmd.Emits})
		}
		doc.Aggregates = append(doc.Aggregates, agg)
	}
	for _, rec := range c.reg.Records {
		rd := registryAgg{Name: rec.Name, PII: rec.StatePII}
		for _, cmd := range rec.Commands {
			rd.Commands = append(rd.Commands, registryCmd{Name: cmd.Name, Emits: cmd.Emits})
		}
		doc.Records = append(doc.Records, rd)
	}
	for _, e := range c.reg.Events {
		doc.Events = append(doc.Events, registryEvent{Name: e.Name, Version: e.SchemaVersion, Publish: e.Publish, Service: e.Service, PII: e.PII})
	}
	react := func(defs []*ReactorDef) []registryReact {
		out := make([]registryReact, 0, len(defs))
		for _, p := range defs {
			rr := registryReact{Name: p.Name, Effects: p.Effects}
			for _, s := range p.Subs {
				rr.Subs = append(rr.Subs, registrySub{Event: s.Event, Dispatches: s.Dispatches})
			}
			// registries generated before Subs existed still render
			if len(rr.Subs) == 0 {
				for _, e := range p.Events {
					rr.Subs = append(rr.Subs, registrySub{Event: e})
				}
			}
			out = append(out, rr)
		}
		return out
	}
	doc.Policies = react(c.reg.Policies)
	doc.Processes = react(c.reg.Processes)
	for _, p := range c.reg.Projections {
		doc.Projections = append(doc.Projections, registryProj{Name: p.Name, Entity: p.Entity, Events: p.Events, PII: p.PII})
	}
	for _, sr := range c.reg.Series {
		doc.Series = append(doc.Series, registrySeries{Name: sr.Name, Table: sr.Table, Time: sr.Time, Dims: sr.Dims, Keys: sr.Keys})
	}
	for _, u := range c.reg.Uploads {
		doc.Uploads = append(doc.Uploads, registryUpload{Name: u.Name, Owner: u.Owner, OnStarted: u.OnStarted, OnUploaded: u.OnUploaded})
	}
	writeJSON(w, http.StatusOK, doc)
}

// --- /runners: checkpoint lag, the "is anything stuck" signal ---

func (c *Client) apiRunners(w http.ResponseWriter, r *http.Request) {
	latest, out, err := c.runners(r.Context())
	if err != nil {
		apiError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if p := c.perf(); p != nil && p.due() {
		p.observe(latest, out) // a lag sample for the Performance tab
	}
	writeJSON(w, http.StatusOK, map[string]any{"latest": latest, "runners": out})
}

// --- /timers: pending schedule, oldest first ---

func (c *Client) apiTimers(w http.ResponseWriter, r *http.Request) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit <= 0 || limit > 1000 {
		limit = 100
	}
	args := []any{c.reg.Service, limit, retryTimerType}
	bind := func(arg any) string { args = append(args, arg); return "$" + strconv.Itoa(len(args)) }
	names, err := c.askedCommands(r.Context(), c.db)
	if err != nil {
		apiError(w, http.StatusInternalServerError, err.Error())
		return
	}
	asked, asks := c.isAsked(names, bind), c.timerSQL()
	rows, err := c.db.Query(r.Context(), `
		SELECT key, `+asks.namespace+`, command_type, fire_at, created_at,
		       CASE WHEN command_type=$3 AND `+asks.readable+` THEN command->'failure' END,
		       command_version, CASE WHEN `+asked+` THEN command END FROM loom_timers
		WHERE service=$1 ORDER BY fire_at ASC LIMIT $2`, args...)
	if err != nil {
		apiError(w, http.StatusInternalServerError, err.Error())
		return
	}
	defer rows.Close()
	type timer struct {
		Key         string           `json:"key"`
		Namespace   string           `json:"namespace"`
		CommandType string           `json:"command_type"`
		FireAt      time.Time        `json:"fire_at"`
		CreatedAt   time.Time        `json:"created_at"`
		Overdue     bool             `json:"overdue"`
		Failure     *WorkflowFailure `json:"failure,omitempty"`
	}
	out := []timer{}
	now := time.Now()
	for rows.Next() {
		var t timer
		var failure, command []byte
		var version int
		if err := rows.Scan(&t.Key, &t.Namespace, &t.CommandType, &t.FireAt, &t.CreatedAt, &failure, &version, &command); err != nil {
			apiError(w, http.StatusInternalServerError, err.Error())
			return
		}
		if len(command) > 0 {
			if namespace, _, ok := c.storedTarget(t.CommandType, version, command); ok {
				t.Namespace = namespace
			}
		}
		if len(failure) > 0 {
			if err := json.Unmarshal(failure, &t.Failure); err != nil {
				apiError(w, http.StatusInternalServerError, "unreadable timer failure")
				return
			}
		}
		// due timers fire within a poll tick; a minute late means stuck
		t.Overdue = now.Sub(t.FireAt) > time.Minute
		out = append(out, t)
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": out})
}

// --- /batches: recent, newest first ---

func (c *Client) apiBatches(w http.ResponseWriter, r *http.Request) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit <= 0 || limit > 1000 {
		limit = 50
	}
	rows, err := c.db.Query(r.Context(), `
		SELECT id, namespace, status, total, done, failed, created_at, updated_at
		FROM loom_batches WHERE service=$1 ORDER BY created_at DESC LIMIT $2`,
		c.reg.Service, limit)
	if err != nil {
		apiError(w, http.StatusInternalServerError, err.Error())
		return
	}
	defer rows.Close()
	out := []Batch{}
	for rows.Next() {
		var b Batch
		var id uuid.UUID
		if err := rows.Scan(&id, &b.Namespace, &b.Status, &b.Total, &b.Done, &b.Failed, &b.CreatedAt, &b.UpdatedAt); err != nil {
			apiError(w, http.StatusInternalServerError, err.Error())
			return
		}
		b.ID = id
		out = append(out, b)
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": out})
}
