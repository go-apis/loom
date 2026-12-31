package loom

import (
	"net/http"
)

// HTTPHandler mounts the whole service as an HTTP API, driven entirely by
// the registry — no per-service handler code. Mount it behind whatever
// auth middleware the deployment uses:
//
//	mux.Handle("/loom/", http.StripPrefix("/loom", cli.HTTPHandler()))
//
// Routes:
//
//	POST /commands/{Command}            dispatch (body = command JSON; 400 names any field the command does not declare)
//	GET  /entities/{Entity}?namespace=  filtered list (field=v, field.gte=v, order, limit, offset)
//	GET  /entities/{Entity}/{id}        one read-model row
//	GET  /records/{Record}/{id}         one state-of-record row
//	GET  /records/{Record}?namespace=   filtered list
//	GET  /aggregates/{Aggregate}/{id}   folded state + version
//	POST /series/{Series}               bulk append observations (body: namespace, rows[]) — idempotent on identity
//	POST /series/{Series}/retract       delete observations by identity (body: namespace, rows[]) — idempotent
//	GET  /series/{Series}?namespace=    time-range read (since, until, order=asc|desc, filters, limit, offset)
//	GET  /series/{Series}/buckets       bucketed aggregates (bucket=day|all&value=col&by=dim,dim&p=50,95 + range/filters)
//	GET  /events                        log browser (repeatable type, aggregate_id, correlation_id, since, until, after_seq, before_seq)
//	GET  /events/stats?since=           counts by event type
//	GET  /effects?status=               effect journal (running = in doubt if sustained, superseded = a failure made obsolete)
//	POST /effects/resolve               settle an in-doubt effect (body: scope, key, result?)
//	GET  /dead_letters                  parked deliveries, by id (runner, after_id, limit)
//	POST /dead_letters/{id}/redrive     re-run one parked delivery
//	POST /dead_letters/{id}/dismiss     take one off the list for good (body: reason; X-Actor), keeping the record
//	GET  /dead_letters/dismissed        what was dismissed, by whom, when and why (limit, after)
//	GET  /retries                       reactions that wait to run again, and why (namespace, process, aggregate, id, limit, after)
//	POST /shred                         delete a stream's @pii data key and files (body: namespace, id) — irreversible
//	GET /dedup                           receipt and replay-guard counts
//	GET /retention                       preview event archival (read only)
//	POST /retention/{action}             archive by policy or restore a stream
//	GET /readiness                       whether this instance can serve (200 or 503), with failed checks' errors
//	GET /diagnostics                     versioned redacted readiness report
//	GET /perf                            recent throughput, fold time and lag
//	GET /resources                       held resources, redacted (driver, status, namespace, limit) (read only)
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
//
// These are the service's private routes, its administration among them, and
// they take the caller's word for who it is (X-Actor). Keep them off the public
// edge: the gateway and its REST handler (graphql.REST) are what serves
// callers, and OperatorHandler is the administration alone.
func (c *Client) HTTPHandler() http.Handler {
	mux := http.NewServeMux()
	c.serviceRoutes(mux)
	c.operatorRoutes(mux)
	return c.refusingWritesOnceClosed(mux)
}

// OperatorHandler mounts what operates the service, and none of HTTPHandler's
// routes that dispatch commands, take uploads and series rows, queue batches
// or serve files: the console, the events log, health and diagnostics, runners,
// effects, dead letters, retention, and the levers that rebuild, replay, shred,
// delete and reset. It also reads entities, records and aggregates, which the
// console browses, with nothing narrowed by @role or @allow. Mount it apart
// from the public routes, behind the operators' own authentication; it checks
// nobody itself:
//
//	mux.Handle("/ops/", operatorsOnly(http.StripPrefix("/ops", cli.OperatorHandler())))
func (c *Client) OperatorHandler() http.Handler {
	mux := http.NewServeMux()
	c.operatorRoutes(mux)
	return c.refusingWritesOnceClosed(mux)
}

// refusingWritesOnceClosed serves mux, and refuses what writes once the client
// is closed.
func (c *Client) refusingWritesOnceClosed(mux http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Whatever writes is a POST. Another instance can take it.
		if r.Method == http.MethodPost {
			if err := c.refused(r.Context()); err != nil {
				apiError(w, http.StatusServiceUnavailable, err.Error())
				return
			}
		}
		mux.ServeHTTP(w, r)
	})
}

func (c *Client) serviceRoutes(mux *http.ServeMux) {
	mux.HandleFunc("POST /commands/{name}", c.apiDispatch)
	mux.HandleFunc("POST /uploads", c.apiCreateUpload)
	mux.HandleFunc("POST /uploads/{session}/parts", c.apiUploadPart)
	mux.HandleFunc("POST /uploads/{session}/complete", c.apiUploadComplete)
	mux.HandleFunc("GET /files", c.apiGetFile)
	mux.HandleFunc("POST /series/{name}", c.apiAppendSeries)
	mux.HandleFunc("POST /series/{name}/retract", c.apiRetractSeries)
	mux.HandleFunc("GET /series/{name}", c.apiQuerySeries)
	mux.HandleFunc("GET /series/{name}/buckets", c.apiSeriesBuckets)
	mux.HandleFunc("GET /entities/{name}/{id}/stream", c.apiEntityStream)
	mux.HandleFunc("GET /aggregates/{name}/{id}/stream", c.apiAggregateStream)
	mux.HandleFunc("POST /batches", c.apiEnqueueBatch)
}

func (c *Client) operatorRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /entities/{name}", c.apiList(c.QueryEntities))
	mux.HandleFunc("GET /entities/{name}/{id}", c.apiGetEntity)
	mux.HandleFunc("GET /records/{name}", c.apiList(c.QueryRecords))
	mux.HandleFunc("GET /records/{name}/{id}", c.apiGetRecord)
	mux.HandleFunc("GET /aggregates/{name}/{id}", c.apiGetAggregate)
	mux.HandleFunc("GET /events", c.apiEvents)
	mux.HandleFunc("GET /events/stats", c.apiEventStats)
	mux.HandleFunc("GET /events/stream", c.apiEventsStream)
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
	mux.HandleFunc("GET /dead_letters/dismissed", c.apiDismissedDeadLetters)
	mux.HandleFunc("POST /dead_letters/{id}/dismiss", c.apiDismiss)
	mux.HandleFunc("GET /retries", c.apiRetries)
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
	mux.HandleFunc("GET /readiness", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		d, status := c.Readiness(r.Context()), http.StatusOK
		if !d.Ready {
			status = http.StatusServiceUnavailable
		}
		writeJSON(w, status, d)
	})
	mux.HandleFunc("GET /diagnostics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		writeJSON(w, http.StatusOK, c.Diagnostics(r.Context()))
	})
	mux.HandleFunc("GET /perf", c.apiPerf)
	mux.HandleFunc("GET /retention", c.apiRetention)
	mux.HandleFunc("POST /retention/{action}", c.apiRetentionAction)
	mux.HandleFunc("GET /resources", c.apiResources)
	mux.HandleFunc("GET /timers", c.apiTimers)
	mux.HandleFunc("GET /batches", c.apiBatches)
	mux.HandleFunc("GET /batches/{id}", c.apiGetBatch)
	mux.HandleFunc("GET /batches/{id}/failures", c.apiBatchFailures)
	mux.HandleFunc("GET /batches/{id}/stream", c.apiBatchStream)
}
