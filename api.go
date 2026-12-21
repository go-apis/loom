package loom

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
)

// HTTPHandler mounts the whole service as an HTTP API, driven entirely by
// the registry — no per-service handler code. Mount it behind whatever
// auth middleware the deployment uses:
//
//	mux.Handle("/loom/", http.StripPrefix("/loom", cli.HTTPHandler()))
//
// Routes:
//
//	POST /commands/{Command}            dispatch (body = command JSON)
//	GET  /entities/{Entity}?namespace=  filtered list (field=v, field.gte=v, order, limit, offset)
//	GET  /entities/{Entity}/{id}        one read-model row
//	GET  /records/{Record}/{id}         one state-of-record row
//	GET  /records/{Record}?namespace=   filtered list
//	GET  /aggregates/{Aggregate}/{id}   folded state + version
//	POST /series/{Series}               bulk append observations (body: namespace, rows[]) — idempotent on identity
//	POST /series/{Series}/retract       delete observations by identity (body: namespace, rows[]) — idempotent
//	GET  /series/{Series}?namespace=    time-range read (since, until, order=asc|desc, filters, limit, offset)
//	GET  /series/{Series}/buckets       bucketed aggregates (bucket=day|all&value=col&by=dim,dim&p=50,95 + range/filters)
//	GET  /events                        log browser (type, aggregate_id, correlation_id, since, until, after_seq)
//	GET  /events/stats?since=           counts by event type
//	GET  /effects?status=               effect journal (running = in doubt if sustained)
//	POST /effects/resolve               settle an in-doubt effect (body: scope, key, result?)
//	GET  /dead_letters                  parked deliveries
//	POST /dead_letters/{id}/redrive     re-run one parked delivery
//	POST /shred                         delete a stream's @pii data key and files (body: namespace, id) — irreversible
//	GET /dedup                           receipt and replay-guard counts
//	GET /retention                       preview event archival (read only)
//	POST /retention/{action}             archive by policy or restore a stream
//	GET /diagnostics                     versioned redacted readiness report
//	GET /perf                            recent throughput, fold time and lag
//	POST /projections/{name}/rebuild    refold one read model; ?online=true streams NDJSON progress
//	POST /runners/{name}/skip           park a stalled projection's failing event to dead letters and advance past it
//	POST /processes/{name}/replay       hand a process events it has been past (body: types[], namespace, aggregate_id, latest_per_aggregate, dry_run)
//	POST /streams/delete                delete streams outright (body: namespace, ids[], rebuild?, dry_run?) — the junk lever, irreversible; dry_run counts and deletes nothing
//	POST /reset                         factory-reset: empty every loom_* table (body: {"confirm": "<service>"}) — irreversible
//	POST /uploads                       open a resumable upload session (body: upload, namespace, id, name, content_type, size)
//	POST /uploads/{session}/parts?n=    s3-multipart dialect: presigned PUT URL for part n
//	POST /uploads/{session}/complete    s3-multipart dialect: assemble parts (body: {parts:[{number,etag}]}) — verified finalize
//	GET  /files?key=                    stream a stored file's bytes
//	GET  /stats                         ops health: outbox, dead letters, timers, effects
func (c *Client) HTTPHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /commands/{name}", c.apiDispatch)
	mux.HandleFunc("POST /uploads", c.apiCreateUpload)
	mux.HandleFunc("POST /uploads/{session}/parts", c.apiUploadPart)
	mux.HandleFunc("POST /uploads/{session}/complete", c.apiUploadComplete)
	mux.HandleFunc("GET /files", c.apiGetFile)
	mux.HandleFunc("GET /entities/{name}", c.apiList(c.QueryEntities))
	mux.HandleFunc("GET /entities/{name}/{id}", c.apiGetEntity)
	mux.HandleFunc("GET /records/{name}", c.apiList(c.QueryRecords))
	mux.HandleFunc("GET /records/{name}/{id}", c.apiGetRecord)
	mux.HandleFunc("GET /aggregates/{name}/{id}", c.apiGetAggregate)
	mux.HandleFunc("POST /series/{name}", c.apiAppendSeries)
	mux.HandleFunc("POST /series/{name}/retract", c.apiRetractSeries)
	mux.HandleFunc("GET /series/{name}", c.apiQuerySeries)
	mux.HandleFunc("GET /series/{name}/buckets", c.apiSeriesBuckets)
	mux.HandleFunc("GET /events", c.apiEvents)
	mux.HandleFunc("GET /events/stats", c.apiEventStats)
	mux.HandleFunc("GET /events/stream", c.apiEventsStream)
	mux.HandleFunc("GET /entities/{name}/{id}/stream", c.apiEntityStream)
	mux.HandleFunc("GET /aggregates/{name}/{id}/stream", c.apiAggregateStream)
	mux.HandleFunc("GET /stats", c.apiStats)
	mux.HandleFunc("GET /dedup", func(w http.ResponseWriter, r *http.Request) {
		stats, err := c.DedupStats(r.Context())
		if err != nil {
			apiError(w, http.StatusInternalServerError, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, stats)
	})
	mux.HandleFunc("GET /effects", c.apiEffects)
	mux.HandleFunc("POST /effects/resolve", c.apiResolveEffect)
	mux.HandleFunc("GET /dead_letters", c.apiDeadLetters)
	mux.HandleFunc("POST /dead_letters/{id}/redrive", c.apiRedrive)
	mux.HandleFunc("POST /shred", c.apiShred)
	mux.HandleFunc("POST /projections/{name}/rebuild", c.apiRebuild)
	mux.HandleFunc("POST /runners/{name}/skip", c.apiSkip)
	mux.HandleFunc("POST /processes/{name}/replay", c.apiReplay)
	mux.HandleFunc("POST /streams/delete", c.apiDeleteStreams)
	mux.HandleFunc("POST /reset", c.apiReset)
	mux.HandleFunc("GET /console", c.apiConsole)
	mux.HandleFunc("GET /registry", c.apiRegistry)
	mux.HandleFunc("GET /runners", c.apiRunners)
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		writeJSON(w, http.StatusOK, c.Health(r.Context()))
	})
	mux.HandleFunc("GET /diagnostics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		writeJSON(w, http.StatusOK, c.Diagnostics(r.Context()))
	})
	mux.HandleFunc("GET /perf", c.apiPerf)
	mux.HandleFunc("GET /retention", c.apiRetention)
	mux.HandleFunc("POST /retention/{action}", c.apiRetentionAction)
	mux.HandleFunc("GET /timers", c.apiTimers)
	mux.HandleFunc("GET /batches", c.apiBatches)
	mux.HandleFunc("POST /batches", c.apiEnqueueBatch)
	mux.HandleFunc("GET /batches/{id}", c.apiGetBatch)
	mux.HandleFunc("GET /batches/{id}/failures", c.apiBatchFailures)
	mux.HandleFunc("GET /batches/{id}/stream", c.apiBatchStream)
	return mux
}

func (c *Client) apiEnqueueBatch(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Namespace string `json:"namespace"`
		Commands  []struct {
			Command string          `json:"command"`
			Body    json.RawMessage `json:"body"`
		} `json:"commands"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		apiError(w, http.StatusBadRequest, err.Error())
		return
	}
	if body.Namespace == "" || len(body.Commands) == 0 {
		apiError(w, http.StatusBadRequest, "namespace and commands are required")
		return
	}
	cmds := make([]Command, 0, len(body.Commands))
	for i, item := range body.Commands {
		cmd, err := c.decodeCommand(item.Command, item.Body)
		if err != nil {
			apiError(w, http.StatusBadRequest, fmt.Sprintf("item %d: %v", i, err))
			return
		}
		cmds = append(cmds, cmd)
	}
	id, err := c.EnqueueBatch(r.Context(), body.Namespace, cmds)
	if err != nil {
		apiError(w, http.StatusUnprocessableEntity, err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"id": id, "total": len(cmds)})
}

func (c *Client) apiGetBatch(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		apiError(w, http.StatusBadRequest, "bad id")
		return
	}
	b, err := c.GetBatch(r.Context(), id)
	if err != nil {
		apiError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if b == nil {
		apiError(w, http.StatusNotFound, "not found")
		return
	}
	writeJSON(w, http.StatusOK, b)
}

func (c *Client) apiBatchFailures(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		apiError(w, http.StatusBadRequest, "bad id")
		return
	}
	failures, err := c.BatchFailures(r.Context(), id)
	if err != nil {
		apiError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": orEmpty(failures)})
}

func (c *Client) apiBatchStream(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		apiError(w, http.StatusBadRequest, "bad id")
		return
	}
	sse, streamErr := newSSE(w)
	if streamErr != nil {
		if errors.Is(streamErr, errStreamingUnsupported) {
			apiError(w, http.StatusInternalServerError, "streaming unsupported")
		}
		return // a failed initial flush has already committed the headers
	}
	var last []byte
	c.streamLoop(r.Context(), sse, func() error {
		b, err := c.GetBatch(r.Context(), id)
		if err != nil || b == nil {
			return err
		}
		raw, err := json.Marshal(b)
		if err != nil {
			return err
		}
		if bytes.Equal(raw, last) {
			return nil
		}
		last = raw
		return sse.event("", "progress", json.RawMessage(raw))
	})
}

func (c *Client) apiCreateUpload(w http.ResponseWriter, r *http.Request) {
	var req UploadRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		apiError(w, http.StatusBadRequest, err.Error())
		return
	}
	req.Origin = r.Header.Get("Origin")
	ctx := WithMeta(r.Context(), Metadata{
		CorrelationID: r.Header.Get("X-Correlation-Id"),
		Actor:         r.Header.Get("X-Actor"),
	})
	up, err := c.CreateUpload(ctx, req)
	if err != nil {
		apiError(w, http.StatusUnprocessableEntity, err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, up)
}

// apiUploadPart and apiUploadComplete are the s3-multipart dialect's
// service half: stores without a self-authenticating session URL
// (MultipartStore) sign each part on demand and assemble on completion.
// Completion is the finalize signal — server-side and Stat-verified,
// never the client's claim.
func (c *Client) apiUploadPart(w http.ResponseWriter, r *http.Request) {
	ms, ok := c.blobs.(MultipartStore)
	if !ok {
		apiError(w, http.StatusNotFound, "the blob store has no multipart dialect")
		return
	}
	n, err := strconv.Atoi(r.URL.Query().Get("n"))
	if err != nil || n < 1 {
		apiError(w, http.StatusBadRequest, "part number ?n= must be a positive integer")
		return
	}
	u, err := ms.SignPart(r.Context(), r.PathValue("session"), n)
	if err != nil {
		apiError(w, http.StatusUnprocessableEntity, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"url": u})
}

func (c *Client) apiUploadComplete(w http.ResponseWriter, r *http.Request) {
	ms, ok := c.blobs.(MultipartStore)
	if !ok {
		apiError(w, http.StatusNotFound, "the blob store has no multipart dialect")
		return
	}
	var body struct {
		Parts []CompletedPart `json:"parts"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		apiError(w, http.StatusBadRequest, err.Error())
		return
	}
	key, err := ms.CompleteUpload(r.Context(), r.PathValue("session"), body.Parts)
	if err != nil {
		apiError(w, http.StatusUnprocessableEntity, err.Error())
		return
	}
	ctx := WithMeta(r.Context(), Metadata{
		CorrelationID: r.Header.Get("X-Correlation-Id"),
		Actor:         r.Header.Get("X-Actor"),
	})
	if err := c.FinalizeUpload(ctx, key); err != nil {
		if errors.Is(err, ErrForeignObject) {
			apiError(w, http.StatusUnprocessableEntity, err.Error())
			return
		}
		apiError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "uploaded", "key": key})
}

func (c *Client) apiGetFile(w http.ResponseWriter, r *http.Request) {
	c.ServeFile(w, r, r.URL.Query().Get("key"))
}

// ServeFile streams one stored file with its content type, length, and
// original filename. It backs the service's GET /files and the
// gateway's — services can stay private; the gateway reaches storage
// through the same client, and callers authorize the key (namespace)
// before calling.
//
// Byte ranges (Range / If-Range, 206 and 416) are honored for seekable
// stores (DirBlobStore) and stores implementing RangeOpener (gblob,
// s3blob), so large downloads can resume. When the store implements
// DownloadSigner and is configured for it, a GET is answered with a 307
// to a short-lived signed storage URL for this one key instead of
// copying bytes through the service; HEAD is always served locally.
// The object is Stat'ed first either way, so a shredded file is a 404,
// never a freshly signed dead link.
func (c *Client) ServeFile(w http.ResponseWriter, r *http.Request, key string) {
	if c.blobs == nil || !cleanBlobKey(key) {
		apiError(w, http.StatusNotFound, "not found")
		return
	}
	info, err := c.blobs.Stat(r.Context(), key)
	if err != nil {
		apiError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if info == nil {
		apiError(w, http.StatusNotFound, "not found")
		return
	}
	name := info.Metadata[metaName]
	if ds, ok := c.blobs.(DownloadSigner); ok && r.Method == http.MethodGet {
		u, err := ds.SignDownload(r.Context(), key, name)
		if err != nil {
			apiError(w, http.StatusInternalServerError, err.Error())
			return
		}
		if u != "" {
			w.Header().Set("Cache-Control", "no-store")
			http.Redirect(w, r, u, http.StatusTemporaryRedirect)
			return
		}
	}
	if info.ContentType != "" {
		w.Header().Set("Content-Type", info.ContentType)
	} else {
		w.Header().Set("Content-Type", "application/octet-stream")
	}
	if name != "" {
		w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=%q", name))
	}
	if ro, ok := c.blobs.(RangeOpener); ok {
		rr := newRangeReader(r.Context(), ro, key, info.Size, r.Header.Get("Range"))
		defer rr.Close()
		http.ServeContent(w, r, "", time.Time{}, rr)
		return
	}
	body, err := c.blobs.Open(r.Context(), key)
	if err != nil {
		apiError(w, http.StatusInternalServerError, err.Error())
		return
	}
	defer body.Close()
	if seeker, ok := body.(io.ReadSeeker); ok {
		http.ServeContent(w, r, "", time.Time{}, seeker)
		return
	}
	w.Header().Set("Content-Length", strconv.FormatInt(info.Size, 10))
	_, _ = io.Copy(w, body)
}

func (c *Client) apiDispatch(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	var cmd Command
	if _, def := c.reg.aggregateForCommand(name); def != nil {
		cmd = def.New()
	} else if _, rdef := c.reg.recordForCommand(name); rdef != nil {
		cmd = rdef.New()
	} else {
		apiError(w, http.StatusNotFound, fmt.Sprintf("unknown command %s", name))
		return
	}
	if err := json.NewDecoder(r.Body).Decode(cmd); err != nil {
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
	err := c.Dispatch(ctx, cmd)
	var conflict *ConflictError
	switch {
	case err == nil:
		writeJSON(w, http.StatusAccepted, map[string]string{"status": "ok"})
	case errors.As(err, &conflict):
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

func (c *Client) apiEvents(w http.ResponseWriter, r *http.Request) {
	p := r.URL.Query()
	q := LogQuery{
		Namespace:     p.Get("namespace"),
		Type:          p.Get("type"),
		AggregateType: p.Get("aggregate_type"),
		AggregateID:   p.Get("aggregate_id"),
		CorrelationID: p.Get("correlation_id"),
		Ascending:     p.Get("order") == "asc",
	}
	if v := p.Get("after_seq"); v != "" {
		q.AfterSeq, _ = strconv.ParseInt(v, 10, 64)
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
	// resolve first (409 if not in doubt), then redrive: a failed redrive
	// leaves the resolve standing and the dead letter in place
	if err := c.resolveEffect(r.Context(), body.Scope, body.Key, body.Result); err != nil {
		apiError(w, http.StatusConflict, err.Error())
		return
	}
	id, err := c.redriveEffectLetter(r.Context(), body.Scope, body.Key)
	if err != nil {
		apiError(w, http.StatusInternalServerError, err.Error())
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
	writeJSON(w, http.StatusOK, map[string]any{"items": orEmpty(letters)})
}

func (c *Client) apiRedrive(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		apiError(w, http.StatusBadRequest, "bad id")
		return
	}
	if err := c.RedriveDeadLetter(r.Context(), id); err != nil {
		apiError(w, http.StatusUnprocessableEntity, err.Error())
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
	writeJSON(w, http.StatusOK, map[string]any{
		"service":            c.reg.Service,
		"outbox_depth":       depth,
		"outbox_oldest_secs": int64(age.Seconds()),
		"dead_letters":       deadLetters,
		"timers_pending":     timers,
		"effects_running":    effectsRunning,
		"effects_failed":     effectsFailed,
	})
}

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

func orEmpty[T any](in []T) []T {
	if in == nil {
		return []T{}
	}
	return in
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
