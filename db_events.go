package loom

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
)

type storedEvent struct {
	Event
	dataRaw []byte
}

// decode turns a stored payload into the typed current-version struct,
// chaining upcast hops when the stored schema_version is behind. Events
// with no declared upcasts keep the permissive behavior: any version
// unmarshals as-is (additive changes stay free). An upcast never gets an
// event without data: it could make one up.
func (c *Client) decode(ctx context.Context, eventType string, storedVersion int, data []byte) (any, error) {
	payload, refused, err := c.unwrapped(eventType, storedVersion, data)
	if refused != nil {
		return nil, undecoded(ctx, eventType, c.reg.eventDef(eventType), refused)
	}
	return payload, err
}

// unwrapped is decode with the error of the decoder by itself, as refused, which is not asked for its text.
func (c *Client) unwrapped(eventType string, storedVersion int, data []byte) (payload any, refused, err error) {
	def := c.reg.eventDef(eventType)
	if def == nil {
		return nil, nil, &UnknownEventError{Type: eventType}
	}
	if len(def.Upcasts) > 0 {
		none := len(data) == 0
		v := storedVersion
		if v == 0 {
			v = 1 // rows from before @v existed
		}
		if v > def.SchemaVersion {
			return nil, nil, &UpcastError{Type: def.Name, Stored: v, To: def.SchemaVersion}
		}
		for ; v < def.SchemaVersion; v++ {
			fn := def.Upcasts[v]
			if fn == nil {
				return nil, nil, &UpcastError{Type: def.Name, Stored: storedVersion, At: v, To: def.SchemaVersion}
			}
			if none {
				return nil, nil, fmt.Errorf("decode %s: the event has no data", eventType)
			}
			out, err := fn(data)
			if err != nil {
				return nil, nil, &UpcastError{Type: def.Name, Stored: storedVersion, At: v, To: def.SchemaVersion, Err: err}
			}
			data = out
		}
	}
	payload = def.New()
	if err := json.Unmarshal(data, payload); err != nil {
		return nil, err, nil
	}
	return payload, nil, nil
}

// undecodedError is that Loom could not decode the data of an event. If the event has @pii fields, the decoder's error can quote a value, and what reads
// the event can be work on another one, or on none, that does not know the value to hide. So a caller gets that error, and what Loom stores has kept in its
// place.
//
// The decoder's error is asked for its text once, as it is wrapped, as in v0.223.0: what it says can hang on how often it was asked. It is not looked at
// again: it is the service's, which can change it at any time.
type undecodedError struct {
	wrapped
	kept   string
	hidden bool // the event has @pii fields. Without them its own text is stored
}

// undecoded names the event as it is stored, which can be an alias of what def calls it.
func undecoded(ctx context.Context, eventType string, def *EventDef, cause error) error {
	e := &undecodedError{
		wrapped: wrapf("decode %s: %w", eventType, cause),
		kept:    fmt.Sprintf("decode %s: %s (%T)", eventType, dataRefused, cause),
		hidden:  len(def.PII) > 0,
	}
	es, _ := ctx.Value(effectScopeKey{}).(*effectScope)
	for ; es != nil; es = es.outer {
		es.undecoded.add(e)
	}
	return e
}

// dataRefused is kept in the place of what the undecodedErrors say if not the same is kept of all.
const dataRefused = "its data is refused"

// undecodedNotes are what the undecodedErrors of a reaction say, noted as they are made. So the text of an effect's error can be stored without that, and the
// error is not asked for its cause: the reaction gets it, and can be the first to ask. A call that did not get the reaction's context notes nothing.
// Its zero value is ready, so a scope that says nothing of it has it too.
type undecodedNotes struct {
	mu   sync.Mutex
	said map[string]bool // the texts to replace
	kept string          // in the place of each: what is true of every noted error, since a text does not tell which one it is of
}

func (n *undecodedNotes) add(e *undecodedError) {
	n.mu.Lock()
	defer n.mu.Unlock()
	switch n.kept {
	case "", e.kept:
		n.kept = e.kept
	default: // of two types of event, or with two types of error
		n.kept = dataRefused
	}
	if !e.hidden {
		return
	}
	if n.said == nil {
		n.said = map[string]bool{}
	}
	n.said[e.text] = true
}

// saidForms are the forms of a text that are looked for in another one: as it is, and as it is between the quotes of %q, of %+q and of encoding/json, which
// can leave <, > and & as they are.
func saidForms(text string) []string {
	var plain strings.Builder
	enc := json.NewEncoder(&plain)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(text)
	inJSON, _ := json.Marshal(text)
	forms := []string{text}
	for _, quoted := range []string{strconv.Quote(text), strconv.QuoteToASCII(text), string(inJSON), strings.TrimSuffix(plain.String(), "\n")} {
		forms = append(forms, quoted[1:len(quoted)-1])
	}
	return forms
}

// in is text with what is kept in the place of what the noted errors say. Places that overlap are replaced as one.
func (n *undecodedNotes) in(text string) string {
	n.mu.Lock()
	said, kept := slices.Collect(maps.Keys(n.said)), n.kept
	n.mu.Unlock()
	type place struct{ from, to int }
	var places []place
	for _, what := range said {
		for _, form := range saidForms(what) {
			for from := 0; ; from++ {
				at := strings.Index(text[from:], form)
				if at < 0 {
					break
				}
				from += at
				places = append(places, place{from, from + len(form)})
			}
		}
	}
	slices.SortFunc(places, func(a, b place) int { return a.from - b.from })
	var out strings.Builder
	end := 0 // of what is written or replaced already
	for _, p := range places {
		if p.from >= end {
			out.WriteString(text[end:p.from])
			out.WriteString(kept)
		}
		end = max(end, p.to)
	}
	return out.String() + text[end:]
}

// undecodedIn is text, of err, with what is kept in the place of what each undecodedError in err says.
func undecodedIn(err error, text string) string {
	var notes undecodedNotes
	notes.addAll(err)
	return notes.in(text)
}

// addAll notes each undecodedError in err. It asks each error on the way for its cause once.
func (n *undecodedNotes) addAll(err error) {
	var within []error
	switch e := err.(type) {
	case nil:
	case *undecodedError:
		n.add(e)
	case *askedError:
		within = []error{e.error}
	case interface{ Unwrap() error }:
		one, _ := guarded(func() (error, error) { return e.Unwrap(), nil })
		within = []error{one}
	case interface{ Unwrap() []error }:
		within, _ = guarded(func() ([]error, error) { return e.Unwrap(), nil })
	}
	for _, err := range within {
		n.addAll(err)
	}
}

// decodeEvent decodes a log-read event's payload, returning a COPY with
// Data set. Buffered events are shared by every runner on this instance —
// decoding must stay local to the caller, never a write to the shared
// pointer. Events that already carry a payload (bus deliveries, redrives)
// pass through untouched.
func (c *Client) decodeEvent(ctx context.Context, evt *Event) (*Event, error) {
	if evt.Data != nil {
		return evt, nil
	}
	payload, err := c.decode(ctx, evt.Type, evt.SchemaVersion, evt.raw)
	if err != nil {
		return nil, err
	}
	local := *evt
	local.Data = payload
	return &local, nil
}

// readLog returns up to limit events after seq for this service — the
// catch-up read that feeds projection and local process runners. Rows are
// decrypted but NOT decoded: the payload rides Event.raw and each runner
// decodes only the types it subscribes to (see decodeEvent). Eager decode
// here meant one row of an undeclared or @retired type failed the whole
// batch — for every runner sharing it through the fan-out buffer, even
// the ones that never look at that type.
//
// It is for the runners, which stop for all streams at an event that does not open. So the error says which one it is.
func (c *Client) readLog(ctx context.Context, q querier, afterSeq int64, limit int) ([]*Event, error) {
	out, err := c.queryEventsAt(ctx, q, logSQL, c.reg.Service, afterSeq, limit)
	if at, ok := err.(*unopenedEvent); ok {
		return nil, errorf("event %d, a %s of %s %s/%s: %w", at.evt.GlobalSeq, at.evt.Type, at.evt.AggregateType, at.evt.Namespace, at.evt.AggregateID, at.error)
	}
	return out, err
}

// readLogFor is readLog for a caller, who gets the error alone.
func (c *Client) readLogFor(ctx context.Context, q querier, afterSeq int64, limit int) ([]*Event, error) {
	return c.queryEvents(ctx, q, logSQL, c.reg.Service, afterSeq, limit)
}

const logSQL = `
	SELECT global_seq, namespace, aggregate_type, aggregate_id, version, type, schema_version, at, correlation_id, causation_id, actor, ` + eventPayloadSQL + `
	FROM loom_events
	WHERE service=$1 AND global_seq > $2
	ORDER BY global_seq ASC
	LIMIT $3`

// unopenedEvent is why evt was not opened.
type unopenedEvent struct {
	error
	evt *Event
}

func (e *unopenedEvent) Unwrap() error { return e.error }

// queryEvents reads this service's events by a query that selects
// readLog's columns in readLog's order, decrypted and not decoded.
//
// All of a stream's events are opened with one key.
func (c *Client) queryEvents(ctx context.Context, q querier, sql string, args ...any) ([]*Event, error) {
	out, err := c.queryEventsAt(ctx, q, sql, args...)
	if at, ok := err.(*unopenedEvent); ok {
		err = at.error
	}
	return out, err
}

// queryEventsAt is queryEvents, and its error can be an unopenedEvent.
func (c *Client) queryEventsAt(ctx context.Context, q querier, sql string, args ...any) (out []*Event, err error) {
	err = c.withOneKey(ctx, func(ctx context.Context) (err error) {
		out, err = c.queryEventsOnce(ctx, q, sql, args...)
		return err
	})
	return out, err
}

func (c *Client) queryEventsOnce(ctx context.Context, q querier, sql string, args ...any) ([]*Event, error) {
	rows, err := q.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []*Event
	for rows.Next() {
		e := &Event{Service: c.reg.Service}
		var packed []byte
		if err := rows.Scan(&e.GlobalSeq, &e.Namespace, &e.AggregateType, &e.AggregateID, &e.Version, &e.Type, &e.SchemaVersion, &e.At, &e.Meta.CorrelationID, &e.Meta.CausationID, &e.Meta.Actor, &e.raw, &packed); err != nil {
			return nil, err
		}
		e.raw, err = c.payload(ctx, e.GlobalSeq, e.raw, packed)
		if err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	// Decrypt only once the rows are closed, on the same q: a key read
	// with the rows still open would wait for a second pooled connection
	// while holding the first, and with every connection held that way
	// the pool deadlocks.
	rows.Close()
	for _, e := range out {
		if e.raw, err = c.decryptEventData(ctx, q, e.Namespace, e.AggregateID, e.Type, e.raw, sealedWhen{seq: e.GlobalSeq, at: e.At}); err != nil {
			return nil, &unopenedEvent{err, e}
		}
		if def := c.reg.eventDef(e.Type); def != nil && len(def.PII) > 0 {
			e.key = keyUseOf(ctx).key(e.Namespace, e.AggregateID)
		}
	}
	return out, nil
}

// maxLogSeq is the reader's starting high-water mark: everything at or
// below it is served to lagging runners by direct log reads.
func (c *Client) maxLogSeq(ctx context.Context) (int64, error) {
	var seq int64
	err := c.db.QueryRow(ctx,
		`SELECT COALESCE(MAX(global_seq), 0) FROM loom_events WHERE service=$1`,
		c.reg.Service).Scan(&seq)
	return seq, err
}
