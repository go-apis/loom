package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"

	"github.com/google/uuid"
)

func (c *Client) apiEffects(w http.ResponseWriter, r *http.Request) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	effects, err := c.Effects(r.Context(), r.URL.Query().Get("status"), limit)
	if err != nil {
		apiError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": orEmpty(effects)})
}

func (c *Client) apiResolveEffect(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Scope  string          `json:"scope"`
		Key    string          `json:"key"`
		Result json.RawMessage `json:"result"`
		// Redrive re-runs the dead letter the effect's reaction parked, in
		// the same request, once the resolve lands
		Redrive bool `json:"redrive"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		apiError(w, http.StatusBadRequest, err.Error())
		return
	}
	if body.Scope == "" || body.Key == "" {
		apiError(w, http.StatusBadRequest, "scope and key are required")
		return
	}
	if !body.Redrive {
		if err := c.ResolveEffect(r.Context(), body.Scope, body.Key, body.Result); err != nil {
			apiError(w, http.StatusConflict, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "resolved"})
		return
	}
	r, leave, ok := c.apiEnter(w, r, "resolve effect")
	if !ok {
		return
	}
	defer leave()
	// resolve first (409 if not in doubt), then redrive: a failed redrive
	// leaves the resolve standing and the dead letter in place
	if err := c.resolveEffect(r.Context(), body.Scope, body.Key, body.Result); err != nil {
		apiError(w, http.StatusConflict, err.Error())
		return
	}
	id, err := c.redriveEffectLetter(r.Context(), body.Scope, body.Key)
	if err != nil {
		apiFail(w, r, http.StatusInternalServerError, err)
		return
	}
	out := map[string]any{"status": "resolved"}
	if id != 0 {
		out["redriven"] = id
	}
	writeJSON(w, http.StatusOK, out)
}

func (c *Client) apiDeadLetters(w http.ResponseWriter, r *http.Request) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	letters, err := c.DeadLetters(r.Context(), limit)
	if err != nil {
		apiError(w, http.StatusInternalServerError, err.Error())
		return
	}
	for i := range letters {
		letters[i].Envelope = c.reg.outsideEnvelope(letters[i].Envelope)
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": orEmpty(letters)})
}

func (c *Client) apiRedrive(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		apiError(w, http.StatusBadRequest, "bad id")
		return
	}
	err = c.RedriveDeadLetter(r.Context(), id)
	if errors.Is(err, ErrDeadLetterRedriving) || errors.Is(err, ErrDeadLetterDismissed) || errors.Is(err, ErrDeliveryLost) {
		apiError(w, http.StatusConflict, err.Error())
		return
	}
	if err != nil {
		apiFail(w, r, http.StatusUnprocessableEntity, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "redriven"})
}

func (c *Client) apiShred(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Namespace string    `json:"namespace"`
		ID        uuid.UUID `json:"id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		apiError(w, http.StatusBadRequest, err.Error())
		return
	}
	if body.Namespace == "" || body.ID == uuid.Nil {
		apiError(w, http.StatusBadRequest, "namespace and id are required")
		return
	}
	if err := c.Shred(r.Context(), body.Namespace, body.ID); err != nil {
		apiError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "shredded"})
}

func (c *Client) apiRebuild(w http.ResponseWriter, r *http.Request) {
	if r.URL.Query().Get("online") == "true" {
		// Keep this request open so disconnecting cancels staging. Before the
		// first progress report, errors are regular HTTP errors. Afterwards the
		// final record must be either a done progress report or an error.
		ctx, cancel := context.WithCancel(r.Context())
		defer cancel()
		enc := json.NewEncoder(w)
		sent := false
		err := c.RebuildOnline(ctx, r.PathValue("name"), &RebuildOnlineOptions{Progress: func(p RebuildProgress) {
			if !sent {
				w.Header().Set("Content-Type", "application/x-ndjson")
				w.Header().Set("Cache-Control", "no-store")
				sent = true
			}
			if err := enc.Encode(p); err != nil {
				cancel()
				return
			}
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
		}})
		if err != nil {
			if !sent {
				apiError(w, http.StatusBadRequest, err.Error())
			} else {
				_ = enc.Encode(map[string]string{"error": err.Error()})
			}
		}
		return
	}
	if err := c.Rebuild(r.Context(), r.PathValue("name")); err != nil {
		apiError(w, http.StatusBadRequest, err.Error())
		return
	}
	w.WriteHeader(http.StatusAccepted)
}

// apiSkip unsticks a stalled projection (GET /runners shows which, and
// on what): 409 when it is not stalled.
func (c *Client) apiSkip(w http.ResponseWriter, r *http.Request) {
	seq, err := c.SkipStalled(r.Context(), r.PathValue("name"))
	if errors.Is(err, ErrNotStalled) {
		apiError(w, http.StatusConflict, err.Error())
		return
	}
	if err != nil {
		apiError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "skipped", "seq": seq})
}

// apiReplay hands a process events it has been past (ReplayProcess). An
// empty body replays everything it subscribes to; dry_run counts first.
func (c *Client) apiReplay(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Types              []string  `json:"types"`
		Namespace          string    `json:"namespace"`
		AggregateID        uuid.UUID `json:"aggregate_id"`
		LatestPerAggregate bool      `json:"latest_per_aggregate"`
		DryRun             bool      `json:"dry_run"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil && !errors.Is(err, io.EOF) {
		apiError(w, http.StatusBadRequest, err.Error())
		return
	}
	res, err := c.ReplayProcess(r.Context(), r.PathValue("name"), ReplayOptions{
		Types: body.Types, Namespace: body.Namespace, AggregateID: body.AggregateID,
		LatestPerAggregate: body.LatestPerAggregate, DryRun: body.DryRun,
	})
	if err != nil {
		apiError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, res)
}

// apiDeleteStreams deletes one or many streams in a namespace. Streams
// with no events are reported in not_found rather than failing the
// batch, so a retried delete converges. rebuild=true refolds every
// affected projection afterwards — the runners do the folding, so the
// response returns as soon as the checkpoints are zeroed.
func (c *Client) apiDeleteStreams(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Namespace string      `json:"namespace"`
		IDs       []uuid.UUID `json:"ids"`
		Rebuild   bool        `json:"rebuild"`
		DryRun    bool        `json:"dry_run"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		apiError(w, http.StatusBadRequest, err.Error())
		return
	}
	if body.Namespace == "" || len(body.IDs) == 0 {
		apiError(w, http.StatusBadRequest, "namespace and ids are required")
		return
	}
	r, leave, ok := c.apiEnter(w, r, "delete stream")
	if !ok {
		return
	}
	defer leave()
	remove, status := c.DeleteStream, "deleted"
	if body.DryRun {
		remove, status = c.PreviewDeleteStream, "previewed"
	}
	total := StreamDeletion{}
	notFound := []uuid.UUID{}
	projections := map[string]bool{}
	for _, id := range body.IDs {
		if !body.DryRun {
			c.log.WarnContext(r.Context(), "DELETE STREAM", "namespace", body.Namespace, "id", id, "actor", r.Header.Get("X-Actor"))
		}
		res, err := remove(r.Context(), body.Namespace, id)
		if err != nil {
			if res == nil && len(body.IDs) > 0 && strings.Contains(err.Error(), "no such stream") {
				notFound = append(notFound, id)
				continue
			}
			if errors.Is(err, ErrTransferStays) {
				apiError(w, http.StatusConflict, err.Error())
				return
			}
			apiError(w, http.StatusInternalServerError, err.Error())
			return
		}
		total.Events += res.Events
		total.Snapshots += res.Snapshots
		total.Outbox += res.Outbox
		total.Rows += res.Rows
		for _, p := range res.Projections {
			projections[p] = true
		}
	}
	rebuilt := []string{}
	for p := range projections {
		total.Projections = append(total.Projections, p)
		if body.Rebuild && !body.DryRun {
			if err := c.Rebuild(r.Context(), p); err != nil {
				apiError(w, http.StatusInternalServerError, fmt.Sprintf("deleted, but rebuild %s: %s", p, err))
				return
			}
			rebuilt = append(rebuilt, p)
		}
	}
	sort.Strings(total.Projections)
	sort.Strings(rebuilt)
	writeJSON(w, http.StatusOK, map[string]any{
		"status": status, "deleted": total, "not_found": notFound, "rebuilt": rebuilt,
	})
}

// apiReset is the console's danger zone: the body must name the service
// verbatim (the type-to-arm flow), so a stray request or a replay
// without the phrase refuses before anything is touched. The wipe
// is logged with the caller's X-Actor before it runs — the last line
// this data ever produces.
func (c *Client) apiReset(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Confirm string `json:"confirm"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Confirm != c.reg.Service {
		apiError(w, http.StatusBadRequest, fmt.Sprintf("confirm must be the service name %q", c.reg.Service))
		return
	}
	c.log.ErrorContext(r.Context(), "RESET: emptying the event store", "actor", r.Header.Get("X-Actor"))
	tables, err := c.Reset(r.Context())
	if err != nil {
		apiError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "reset", "tables": tables})
}

func (c *Client) apiStats(w http.ResponseWriter, r *http.Request) {
	depth, age, err := c.OutboxDepth(r.Context())
	if err != nil {
		apiError(w, http.StatusInternalServerError, err.Error())
		return
	}
	var deadLetters, timers, effectsRunning, effectsFailed int64
	_ = c.db.QueryRow(r.Context(), `SELECT count(*) FROM loom_dead_letters WHERE service=$1`, c.reg.Service).Scan(&deadLetters)
	_ = c.db.QueryRow(r.Context(), `SELECT count(*) FROM loom_timers WHERE service=$1`, c.reg.Service).Scan(&timers)
	_ = c.db.QueryRow(r.Context(), `SELECT count(*) FILTER (WHERE status='running'), count(*) FILTER (WHERE status='failed') FROM loom_effects WHERE service=$1 AND status <> 'done'`, c.reg.Service).Scan(&effectsRunning, &effectsFailed)
	stats := map[string]any{
		"service":            c.reg.Service,
		"outbox_depth":       depth,
		"outbox_oldest_secs": int64(age.Seconds()),
		"dead_letters":       deadLetters,
		"timers_pending":     timers,
		"effects_running":    effectsRunning,
		"effects_failed":     effectsFailed,
	}
	kept, err := c.keepsLedgers(r.Context())
	if err != nil {
		apiError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if kept {
		var waiting int64
		if err := c.db.QueryRow(r.Context(), `SELECT count(*) FROM loom_ledger_pending WHERE service=$1`, c.reg.Service).Scan(&waiting); err != nil {
			apiError(w, http.StatusInternalServerError, noLedgerError("pending transfers", err).Error())
			return
		}
		stats["ledger_pending"] = waiting
	}
	writeJSON(w, http.StatusOK, stats)
}

func (c *Client) apiRetention(w http.ResponseWriter, r *http.Request) {
	rows, err := c.PreviewRetention(r.Context())
	if err != nil {
		apiError(w, 500, err.Error())
		return
	}
	writeJSON(w, 200, map[string]any{
		"service": c.reg.Service, "dry_run": c.retentionDryRun, "aggregates": rows,
		"remote": c.archiveStore != nil, "auto_offload": c.archiveOffload, "cache": c.ArchiveCacheStats(),
	})
}

func (c *Client) apiRetentionAction(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Confirm   string    `json:"confirm"`
		Aggregate string    `json:"aggregate"`
		Namespace string    `json:"namespace"`
		ID        uuid.UUID `json:"id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Confirm == "" || req.Confirm != c.reg.Service || c.reg.aggregateDef(req.Aggregate) == nil {
		apiError(w, 400, "confirm the service and specify a known aggregate")
		return
	}
	var n int
	var err error
	switch r.PathValue("action") {
	case "archive":
		n, err = c.ArchiveEvents(r.Context(), req.Aggregate)
	case "restore":
		if req.ID == uuid.Nil || req.Namespace == "" {
			apiError(w, 400, "restore requires a namespace and stream id")
			return
		}
		n, err = c.RestoreStream(r.Context(), req.Aggregate, req.Namespace, req.ID)
	default:
		apiError(w, 404, "unknown retention action")
		return
	}
	if err != nil {
		apiError(w, 422, err.Error())
		return
	}
	writeJSON(w, 200, map[string]int{"events": n})
}
