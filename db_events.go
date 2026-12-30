package loom

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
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
				return nil, asked(&UpcastError{Type: def.Name, Stored: storedVersion, At: v, To: def.SchemaVersion, Err: err})
			}
			data = out
		}
	}
	payload := def.New()
	if err := json.Unmarshal(data, payload); err != nil {
		return nil, asked(undecoded(def, data, err))
	}
	return payload, nil
}

// undecodedError is that Loom could not decode the data of an event with @pii fields. The decoder's error can quote a value, and what
// reads the event can be work on another one, or on none, that does not know the value to hide. So its text says where it failed, and
// only who unwraps it sees the cause.
type undecodedError struct {
	text  string
	cause error
}

func (e *undecodedError) Error() string { return e.text }
func (e *undecodedError) Unwrap() error { return e.cause }

func undecoded(def *EventDef, data []byte, cause error) error {
	if len(def.PII) == 0 {
		return fmt.Errorf("decode %s: %w", def.Name, asked(cause))
	}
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
	return &undecodedError{fmt.Sprintf("decode %s: %s is refused (%T)", def.Name, what, cause), cause}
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
func (c *Client) readLog(ctx context.Context, q querier, afterSeq int64, limit int) ([]*Event, error) {
	return c.queryEvents(ctx, q, `
		SELECT global_seq, namespace, aggregate_type, aggregate_id, version, type, schema_version, at, correlation_id, causation_id, actor, `+eventPayloadSQL+`
		FROM loom_events
		WHERE service=$1 AND global_seq > $2
		ORDER BY global_seq ASC
		LIMIT $3`,
		c.reg.Service, afterSeq, limit)
}

// queryEvents reads this service's events by a query that selects
// readLog's columns in readLog's order, decrypted and not decoded.
//
// All of a stream's events are opened with one key.
func (c *Client) queryEvents(ctx context.Context, q querier, sql string, args ...any) (out []*Event, err error) {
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
			// The runners stop here for all streams, so say which one it is.
			return nil, fmt.Errorf("event %d, a %s of %s %s/%s: %w", e.GlobalSeq, e.Type, e.AggregateType, e.Namespace, e.AggregateID, err)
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
