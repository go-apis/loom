package loom

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Streaming is one-directional by design (server → client) and rides plain
// HTTP as SSE: browser-native EventSource, proxy/Cloud-Run/Workers
// friendly. The global sequence makes every stream resumable — the SSE id
// is the sequence, and EventSource's automatic Last-Event-ID reconnect
// picks up exactly where it left off.

// Watch registers a wake-up channel signalled whenever this service's
// log may have advanced — local dispatches and, via LISTEN, other
// instances'. The signal is a coalesced hint with no payload: reload
// and diff. cancel unregisters. This is the primitive behind the SSE
// endpoints and the gateway's subscriptions. WatchChanges tells which
// events committed, and takes a filter.
func (c *Client) Watch() (<-chan struct{}, func()) {
	return c.watchLog()
}

// watchLog registers a wake-up channel signalled whenever this service's
// log may have advanced (local dispatches and, via LISTEN, other
// instances').
func (c *Client) watchLog() (<-chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	c.watchMu.Lock()
	c.watchers[ch] = true
	c.watchMu.Unlock()
	return ch, func() {
		c.watchMu.Lock()
		delete(c.watchers, ch)
		c.watchMu.Unlock()
	}
}

func (c *Client) broadcastLog() {
	select {
	case c.readerNudge <- struct{}{}:
	default:
	}
	c.watchMu.Lock()
	for ch := range c.watchers {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	c.watchMu.Unlock()
}

// notifyLog tells the service's other instances that the log has moved,
// soon after an append commits and outside its transaction. Notifies
// coalesce: the channel holds one pending wake, so every append that
// commits while a notify is in flight is carried by the next one — one
// pg_notify (and one pooled connection) per burst, not per append, and no
// added wait when appends are sparse. A notify that fails or never runs
// is a lost wake: the other instances' runners find the events on their
// poll.
func (c *Client) notifyLog() {
	if c.pool == nil {
		return // SQLite has no other instance to notify.
	}
	if c.stepped {
		return // nor has a stepper
	}
	c.notifyMu.Lock()
	if c.notifying {
		c.notifyPending = true
		c.notifyMu.Unlock()
		return
	}
	c.notifying = true
	c.notifyMu.Unlock()
	if !c.work.join() {
		c.runNotifier() // the client has closed: no goroutine may outlive its caller
		return
	}
	go func() {
		defer c.work.leave()
		c.runNotifier()
	}()
}

func (c *Client) runNotifier() {
	channel := "loom_" + c.reg.Service
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, err := c.db.Exec(ctx, `SELECT pg_notify($1, '')`, channel)
		cancel()
		if err != nil {
			c.log.Warn("log notify failed: other instances wait for their poll", "error", err)
		}
		c.notifyMu.Lock()
		if c.notifyPending {
			c.notifyPending = false
			c.notifyMu.Unlock()
			continue
		}
		// No goroutine remains asleep for the lifetime of a short-lived client.
		// Holding notifyMu makes this hand-back atomic with the next append.
		c.notifying = false
		c.notifyMu.Unlock()
		return
	}
}

// listenLoop subscribes to the service's pg_notify channel so runners and
// SSE watchers on THIS instance wake for OTHER instances' writes.
func (c *Client) listenLoop(ctx context.Context) {
	channel := "loom_" + c.reg.Service
	for ctx.Err() == nil {
		if err := c.listenOnce(ctx, channel); err != nil && ctx.Err() == nil {
			c.log.WarnContext(ctx, "listen loop reconnecting", "error", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(2 * time.Second):
			}
		}
	}
}

func (c *Client) listenOnce(ctx context.Context, channel string) error {
	conn, err := c.db.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	// A LISTEN session must never be returned to the request pool still
	// subscribed. Close rather than reset: this also drops queued notices.
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = conn.Conn().Close(closeCtx)
	}()
	if _, err := conn.Exec(ctx, "LISTEN "+pgIdent(channel)); err != nil {
		return err
	}
	// Notifications may have been lost while disconnected (including key
	// shreds and fork aliases). Re-read data and refresh watchers after LISTEN
	// is active, so the refresh cannot fall into another subscription gap.
	c.clearKeyCache()
	c.fan.flush()
	c.broadcastLog()
	select {
	case c.beatNudge <- struct{}{}:
	default:
	}
	for {
		n, err := waitLogNotification(ctx, conn.Conn())
		if err != nil {
			return err
		}
		// shred notifications evict cached data keys on every instance —
		// and the fan-out buffer, whose events were decrypted pre-shred
		if rest, ok := strings.CutPrefix(n.Payload, "shred:"); ok {
			if ns, id, ok := strings.Cut(rest, ":"); ok {
				c.dropDEK(ns, id)
				c.fan.flush()
			}
			continue
		}
		// a fork's key alias was written: drop a cached "no alias"
		if rest, ok := strings.CutPrefix(n.Payload, "keys:"); ok {
			if ns, id, ok := strings.Cut(rest, ":"); ok {
				c.dropDEK(ns, id)
			}
			continue
		}
		// an instance announced itself: look again at who is alive now,
		// not at the next beat (instances.go)
		if n.Payload == instanceArrived {
			select {
			case c.beatNudge <- struct{}{}:
			default:
			}
			continue
		}
		c.broadcastLog()
	}
}

// notificationSession lets the liveness rule run under synctest's clock
// without a network socket. pgx.Conn is the production implementation.
type notificationSession interface {
	WaitForNotification(context.Context) (*pgconn.Notification, error)
	Ping(context.Context) error
}

func waitLogNotification(ctx context.Context, conn notificationSession) (*pgconn.Notification, error) {
	return waitLogNotificationEvery(ctx, conn, 30*time.Second)
}

// A per-call interval lets real-socket tests exercise the timeout/ping path
// without a mutable process-wide timer setting or a 30-second sleep.
func waitLogNotificationEvery(ctx context.Context, conn notificationSession, every time.Duration) (*pgconn.Notification, error) {
	for {
		// A half-open idle socket must not hide lost notifications indefinitely.
		wait, cancel := context.WithTimeout(ctx, every)
		n, err := conn.WaitForNotification(wait)
		cancel()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			return n, err
		}
		probe, cancel := context.WithTimeout(ctx, 5*time.Second)
		err = conn.Ping(probe)
		cancel()
		if err != nil {
			return nil, err
		}
	}
}

func pgIdent(s string) string {
	return pgx.Identifier{s}.Sanitize()
}

// --- SSE plumbing ---

const streamHeartbeat = 15 * time.Second

type sseWriter struct {
	w http.ResponseWriter
}

var errStreamingUnsupported = errors.New("loom: streaming unsupported")

func newSSE(w http.ResponseWriter) (*sseWriter, error) {
	_, ok := w.(http.Flusher)
	if !ok {
		return nil, errStreamingUnsupported
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	if err := http.NewResponseController(w).Flush(); err != nil {
		return nil, err
	}
	return &sseWriter{w: w}, nil
}

func (s *sseWriter) event(id, event string, data any) error {
	raw, err := json.Marshal(data)
	if err != nil {
		return err
	}
	var frame strings.Builder
	if id != "" {
		fmt.Fprintf(&frame, "id: %s\n", id)
	}
	if event != "" {
		fmt.Fprintf(&frame, "event: %s\n", event)
	}
	fmt.Fprintf(&frame, "data: %s\n\n", raw)
	if _, err := io.WriteString(s.w, frame.String()); err != nil {
		return err
	}
	return http.NewResponseController(s.w).Flush()
}

func (s *sseWriter) ping() error {
	if _, err := io.WriteString(s.w, ": ping\n\n"); err != nil {
		return err
	}
	return http.NewResponseController(s.w).Flush()
}

// streamLoop runs the shared wait/step cycle: step on every log wake-up,
// heartbeat on the ticker, exit with the request.
func (c *Client) streamLoop(ctx context.Context, sse *sseWriter, step func() error) {
	wake, cancel := c.watchLog()
	defer cancel()
	heartbeat := time.NewTicker(streamHeartbeat)
	defer heartbeat.Stop()
	// poll fallback: LISTEN covers other instances, but belt-and-braces
	poll := time.NewTicker(2 * time.Second)
	defer poll.Stop()

	if err := step(); err != nil {
		return
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-wake:
		case <-poll.C:
		case <-heartbeat.C:
			if err := sse.ping(); err != nil {
				return
			}
			continue
		}
		if err := step(); err != nil {
			return
		}
	}
}

// GET /events/stream — live log tail. Starts after ?after_seq, the
// Last-Event-ID reconnect header, or "now". Same filters as /events,
// without its time range, before_seq and order.
func (c *Client) apiEventsStream(w http.ResponseWriter, r *http.Request) {
	p := r.URL.Query()
	q := LogQuery{
		Namespace:     p.Get("namespace"),
		Types:         apiEventTypes(p),
		AggregateType: p.Get("aggregate_type"),
		AggregateID:   p.Get("aggregate_id"),
		CorrelationID: p.Get("correlation_id"),
		Ascending:     true,
		Limit:         500,
	}
	cursor := int64(-1)
	if v := r.Header.Get("Last-Event-ID"); v != "" {
		cursor, _ = strconv.ParseInt(v, 10, 64)
	} else if v := p.Get("after_seq"); v != "" {
		cursor, _ = strconv.ParseInt(v, 10, 64)
	}
	if cursor < 0 {
		// default: only new events from here on
		if err := c.db.QueryRow(r.Context(), `SELECT coalesce(max(global_seq), 0) FROM loom_events WHERE service=$1`, c.reg.Service).Scan(&cursor); err != nil {
			apiError(w, http.StatusInternalServerError, err.Error())
			return
		}
	}

	sse, streamErr := newSSE(w)
	if streamErr != nil {
		if errors.Is(streamErr, errStreamingUnsupported) {
			apiError(w, http.StatusInternalServerError, "streaming unsupported")
		}
		return // a failed initial flush has already committed the headers
	}
	c.streamLoop(r.Context(), sse, func() error {
		for {
			q.AfterSeq = cursor
			entries, err := c.QueryLog(r.Context(), q)
			if err != nil || len(entries) == 0 {
				return err
			}
			for _, e := range entries {
				if err := sse.event(strconv.FormatInt(e.GlobalSeq, 10), e.Type, e); err != nil {
					return err
				}
				cursor = e.GlobalSeq
			}
			if len(entries) < q.Limit {
				return nil
			}
		}
	})
}

// GET /entities/{name}/{id}/stream — read-model watch: the current row
// immediately, then a fresh copy on every change.
func (c *Client) apiEntityStream(w http.ResponseWriter, r *http.Request) {
	c.docStream(w, r, func(ns string, id uuid.UUID) (any, error) {
		return c.Entity(r.Context(), r.PathValue("name"), ns, id)
	})
}

// GET /aggregates/{name}/{id}/stream — folded state + version on change.
func (c *Client) apiAggregateStream(w http.ResponseWriter, r *http.Request) {
	c.docStream(w, r, func(ns string, id uuid.UUID) (any, error) {
		name := r.PathValue("name")
		state, version, err := c.Load(r.Context(), name, ns, id)
		if err != nil || version == 0 {
			return nil, err
		}
		var out any = state
		if def := c.reg.aggregateDef(name); def != nil {
			out = RedactSecrets(state, def.StateSecret)
		}
		return map[string]any{"version": version, "state": out}, nil
	})
}

func (c *Client) docStream(w http.ResponseWriter, r *http.Request, load func(ns string, id uuid.UUID) (any, error)) {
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
	sse, streamErr := newSSE(w)
	if streamErr != nil {
		if errors.Is(streamErr, errStreamingUnsupported) {
			apiError(w, http.StatusInternalServerError, "streaming unsupported")
		}
		return // a failed initial flush has already committed the headers
	}
	var last []byte
	c.streamLoop(r.Context(), sse, func() error {
		doc, err := load(ns, id)
		if err != nil {
			return err
		}
		if doc == nil {
			return nil
		}
		raw, err := json.Marshal(doc)
		if err != nil {
			return err
		}
		if bytes.Equal(raw, last) {
			return nil
		}
		last = raw
		return sse.event("", "change", json.RawMessage(raw))
	})
}

func (c *Client) clearKeyCache() {
	c.dekMu.Lock()
	c.dekEpoch++
	c.deks = map[string][]byte{}
	c.keyHomes = map[string]string{}
	c.dekMu.Unlock()
}
