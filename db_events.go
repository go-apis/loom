package loom

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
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
func (c *Client) decode(eventType string, storedVersion int, data []byte) (any, error) {
	def := c.reg.eventDef(eventType)
	if def == nil {
		return nil, &UnknownEventError{Type: eventType}
	}
	if len(data) == 0 {
		return nil, fmt.Errorf("decode %s: the event has no data", eventType)
	}
	if len(def.Upcasts) > 0 {
		v := storedVersion
		if v == 0 {
			v = 1 // rows from before @v existed
		}
		if v > def.SchemaVersion {
			return nil, &UpcastError{Type: def.Name, Stored: v, To: def.SchemaVersion}
		}
		for ; v < def.SchemaVersion; v++ {
			fn := def.Upcasts[v]
			if fn == nil {
				return nil, &UpcastError{Type: def.Name, Stored: storedVersion, At: v, To: def.SchemaVersion}
			}
			out, err := fn(data)
			if err != nil {
				return nil, &UpcastError{Type: def.Name, Stored: storedVersion, At: v, To: def.SchemaVersion, Err: err}
			}
			data = out
		}
	}
	payload := def.New()
	if err := json.Unmarshal(data, payload); err != nil {
		return nil, undecoded(def, data, err)
	}
	return payload, nil
}

// undecodedError is that Loom could not decode the data of an event with @pii fields. The decoder's error can quote a value, and what
// reads the event can be work on another one, or on none, that does not know the value to hide. So a caller gets that error, and what Loom
// stores has kept in its place, which says where it failed (undecodedIn). That is found out only then: it decodes again and asks the decoder's
// error, which a caller can be the first to ask.
type undecodedError struct {
	wrapped
	at   string // of the event in its stream, if that is known
	kept func() string
}

// undecodedIn is text, of err, with what is kept of each undecodedError in it. It looks for the text of that as it stands, and as it is between the
// quotes of %q and of json.Marshal.
func undecodedIn(err error, text string) string {
	var within []error
	switch e := err.(type) {
	case nil:
		return text
	case *undecodedError:
		said, kept := e.Error(), e.at+e.kept()
		quoted := strconv.Quote(said)
		inJSON, _ := json.Marshal(said)
		return strings.NewReplacer(said, kept, quoted[1:len(quoted)-1], kept, string(inJSON[1:len(inJSON)-1]), kept).Replace(text)
	case *askedError:
		within = []error{e.error}
	case interface{ Unwrap() error }:
		one, _ := guarded(func() (error, error) { return e.Unwrap(), nil })
		within = []error{one}
	case interface{ Unwrap() []error }:
		within, _ = guarded(func() ([]error, error) { return e.Unwrap(), nil })
	}
	for _, err := range within {
		text = undecodedIn(err, text)
	}
	return text
}

func undecoded(def *EventDef, data []byte, cause error) error {
	if len(def.PII) == 0 {
		return errorf("decode %s: %w", def.Name, cause)
	}
	return &undecodedError{wrapped: wrapf("decode %s: %w", def.Name, cause), kept: sync.OnceValue(func() string {
		what := "its data"
		_, _ = guarded(func() (any, error) { // the decoder can be the service's
			var doc map[string]json.RawMessage
			_ = json.Unmarshal(data, &doc)
			for name, value := range doc {
				if _, declared := member(reflect.TypeOf(def.New()), name); !declared {
					continue
				}
				alone, _ := json.Marshal(map[string]json.RawMessage{name: value})
				if err := json.Unmarshal(alone, def.New()); err != nil && err.Error() == cause.Error() {
					what = fmt.Sprintf("its field %q", name)
				}
			}
			return nil, nil
		})
		return fmt.Sprintf("decode %s: %s is refused (%T)", def.Name, what, cause)
	})}
}

// decodeEvent decodes a log-read event's payload, returning a COPY with
// Data set. Buffered events are shared by every runner on this instance —
// decoding must stay local to the caller, never a write to the shared
// pointer. Events that already carry a payload (bus deliveries, redrives)
// pass through untouched.
func (c *Client) decodeEvent(evt *Event) (*Event, error) {
	if evt.Data != nil {
		return evt, nil
	}
	payload, err := c.decode(evt.Type, evt.SchemaVersion, evt.raw)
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
