package loom

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
)

// A stream whose key was replaced: it was shredded, and later @pii data made a
// new key. A ciphertext does not say which key sealed it, and one sealed under
// the erased key fails like a damaged one. So a field that does not open reads
// as the zero value only if it was sealed before the present key was made.
// Anything else that does not open is an error, as is a key that cannot be had.
// This is asked only once a field has failed to open.
//
// How that is known:
//
//   - Of an event under a key of this release: by its place in the log. The key
//     says which event was the last one when it was made (minted_after), and no
//     clock is involved. The copies in a fork are later than the key of their
//     source can be, so what counts is the place of the event they were copied
//     from. If that one is deleted its time decides, which the copy has kept.
//   - Of an event under a key that v0.223.0 or an older release made: by its
//     time, set by the application, against the key's created_at, set by the
//     database. The event that brought the key about can look older than it by
//     as much as the clocks differ, and always does on SQLite. Within
//     closeToKey it therefore needs more: see sealedEarlier.
//   - Of a snapshot: as of the event whose version it has.
//   - Of rows (read models, records, timers, plans, batches, letters): by the
//     time of the row against the key's. Both are the database's, on PostgreSQL
//     the start of the transaction.
//
// When that is too close to tell, the field fails and is not redacted:
//
//   - An event that was sealed under the erased key and committed after the new
//     one was made: by a dispatch that was under way during the Shred, or on an
//     instance that had not heard of it yet.
//   - A row whose transaction began after that of the new key, but which was
//     sealed with the erased one.
//   - Under a key of an older release, an event of an application whose clock is
//     ahead of the database's by more than the time between it and the new key.
//
// The way out is to Shred the stream again. That erases the newer data too, and
// the next key is then made by this release, after all of it. The other way
// round, under a key of an older release a damaged event reads as the zero value
// if its application's clock was more than closeToKey behind the database's when
// the key was made, and it was written within that time.

// closeToKey is how much older than its key an event must be for its time alone
// to prove it: more than clocks differ, or than it takes to have a key wrapped.
const closeToKey = 5 * time.Second

// sealedWhen says when a document was sealed, as far as is known without asking.
type sealedWhen struct {
	seq int64     // the event it is part of, 0 if it is of none
	at  time.Time // of the event or of the row, zero if not known
	// find is asked instead, for what the caller has not read. No document of
	// an ordinary load or dispatch needs it.
	find func(ctx context.Context, q querier) (sealedWhen, error)
}

// unopenedError is a sealed field that the stream's key does not open, and that
// was not shown to be older than the key. A key that cannot be had is another
// error.
type unopenedError struct {
	field string
	err   error
}

func (e *unopenedError) Error() string { return fmt.Sprintf("loom: field %s: %v", e.field, e.err) }
func (e *unopenedError) Unwrap() error { return e.err }

// unwrapError is a stream's key that the KeyWrapper does not unwrap.
type unwrapError struct{ wrapped }

// keyRefused is that error in the context of a load that is done again without the key (foldState).
type keyRefused struct{}

// openPIIFields opens fields of doc in place, and drops those that are erased.
// It answers how many it dropped.
func (c *Client) openPIIFields(ctx context.Context, q querier, namespace string, id uuid.UUID, doc map[string]json.RawMessage, fields []string, key *dataKey, when sealedWhen) (erased int64, err error) {
	var older *bool // than key
	opened := false
	for i := 0; i < len(fields); i++ {
		f := fields[i]
		raw, ok := doc[f]
		if !ok || !isSealed(raw) || slices.Contains(fields[:i], f) { // the value of one that is opened can look sealed
			continue
		}
		if key == nil { // shredded: redact
			if m, ok := ctx.Value(rebuildRedactions{}).(map[string]bool); ok {
				m[namespace+"/"+id.String()] = true
			}
			delete(doc, f)
			erased++
			continue
		}
		plain, failed := openField(key.dek, raw)
		if failed == nil {
			if !keyUseOf(ctx).use(namespace, id, key) {
				return erased, errKeyReplaced
			}
			opened = true
			doc[f] = plain
			continue
		}
		if older == nil {
			is, err := c.sealedBefore(ctx, q, id, key, when)
			if err != nil {
				return erased, err
			}
			older = &is
		}
		if *older {
			delete(doc, f)
			erased++
			continue
		}
		// The key can be one that was cached before a shred by another instance,
		// which this one has not heard of. Then what it has opened, here or
		// elsewhere in the unit (dek), does not count either.
		c.dropDEK(key.namespace, id.String())
		c.dropDEK(namespace, id.String())
		now, err := c.dek(ctx, q, namespace, id, false)
		if err != nil {
			return erased, err
		}
		if !key.same(now) {
			if opened {
				return erased, errKeyReplaced
			}
			key, older = now, nil
			i-- // this field again
			continue
		}
		return erased, &unopenedError{f, failed}
	}
	return erased, nil
}

func openField(dek []byte, raw json.RawMessage) (json.RawMessage, error) {
	var s string
	_ = json.Unmarshal(raw, &s)
	ct, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(s, piiPrefix))
	if err != nil {
		return nil, fmt.Errorf("bad pii ciphertext: %w", err)
	}
	return open(dek, ct)
}

// sealedBefore reports whether it is certain that a document of the stream was
// sealed before key was made, so with one that is erased.
func (c *Client) sealedBefore(ctx context.Context, q querier, id uuid.UUID, key *dataKey, when sealedWhen) (bool, error) {
	if when.find != nil {
		var err error
		if when, err = when.find(ctx, q); err != nil {
			return false, err
		}
	}
	older := !when.at.IsZero() && when.at.Before(key.created)
	if when.seq == 0 {
		return older, nil
	}
	if key.mintedAfter < 0 {
		if !older || key.created.Sub(when.at) > closeToKey {
			return older, nil
		}
		return c.sealedEarlier(ctx, q, id, key, when.seq)
	}
	for seq := when.seq; seq > key.mintedAfter; {
		var cause string
		err := q.QueryRow(ctx, `SELECT causation_id FROM loom_events WHERE service=$1 AND global_seq=$2`, c.reg.Service, seq).Scan(&cause)
		if errors.Is(err, ErrNoRows) {
			// the source of a copy is gone, but the copy has its time
			return older && seq != when.seq, nil
		}
		if err != nil {
			return false, err
		}
		_, _, from, copied := ForkedFrom(&Event{Meta: Metadata{CausationID: cause}})
		if !copied || from >= seq {
			return false, nil
		}
		seq = from
	}
	return true, nil
}

// sealedEarlier tells an event just before a key of an older release from the
// one that the key was made for, whose time is before the key's as well when it
// was taken first (always on SQLite), or by a clock that is behind.
//
// PostgreSQL knows the transaction that wrote each. On SQLite there is one
// clock: if a later unit of work on the stream has a time before the key's, then
// the event was committed before the key was made.
func (c *Client) sealedEarlier(ctx context.Context, q querier, id uuid.UUID, key *dataKey, seq int64) (earlier bool, err error) {
	if c.pool != nil {
		err = q.QueryRow(ctx, `
			SELECT NOT EXISTS (SELECT 1 FROM loom_events e, loom_keys k
				WHERE e.service=$1 AND e.global_seq=$2 AND k.service=$1 AND k.namespace=$3 AND k.stream_id=$4
				AND e.xmin::text = k.xmin::text)`,
			c.reg.Service, seq, key.namespace, id).Scan(&earlier)
		return earlier, err
	}
	err = q.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM loom_events e JOIN loom_events later
			ON later.service=e.service AND later.namespace=e.namespace AND later.aggregate_type=e.aggregate_type
			AND later.aggregate_id=e.aggregate_id AND later.version > e.version
			WHERE e.service=$1 AND e.global_seq=$2 AND later.correlation_id <> e.correlation_id AND later.at < $3)`,
		c.reg.Service, seq, key.created).Scan(&earlier)
	return earlier, err
}

// snapshotSealed is when the snapshot of a version was sealed: with the event of
// that version, or by a backfill after it, from no later event.
func (c *Client) snapshotSealed(aggregate, namespace string, id uuid.UUID, version int) sealedWhen {
	return sealedWhen{find: func(ctx context.Context, q querier) (when sealedWhen, err error) {
		err = q.QueryRow(ctx, `SELECT global_seq, at FROM loom_events WHERE `+replayStream+` AND version=$5`,
			c.reg.Service, namespace, aggregate, id, version).Scan(&when.seq, &when.at)
		if errors.Is(err, ErrNoRows) {
			err = nil
		}
		return when, err
	}}
}

// batchSealed is when the commands of a batch were sealed: before its row was
// written, and on PostgreSQL in the same transaction.
func (c *Client) batchSealed(batch uuid.UUID) sealedWhen {
	return sealedWhen{find: func(ctx context.Context, q querier) (when sealedWhen, err error) {
		err = q.QueryRow(ctx, `SELECT created_at FROM loom_batches WHERE service=$1 AND id=$2`, c.reg.Service, batch).Scan(&when.at)
		if errors.Is(err, ErrNoRows) {
			err = nil
		}
		return when, err
	}}
}

// keyReplaced reports whether the stream's key is certain to have replaced one:
// its first event with a sealed field is older than the key.
func (c *Client) keyReplaced(ctx context.Context, q querier, namespace string, id uuid.UUID) (bool, error) {
	key, err := c.dek(ctx, q, namespace, id, false)
	if err != nil || key == nil {
		return false, err
	}
	var owners []string
	for _, a := range c.reg.Aggregates {
		owners = append(owners, a.Name)
	}
	for _, r := range c.reg.Records {
		owners = append(owners, r.Name)
	}
	of, names := c.typeIn("aggregate_type", 3, owners)
	type event struct {
		seq          int64
		at           time.Time
		data, packed []byte
	}
	for after := int64(0); ; {
		rows, err := q.Query(ctx, `SELECT global_seq, at, `+eventPayloadSQL+` FROM loom_events
			WHERE service=$1 AND namespace=$2 AND `+of+` AND aggregate_id=$4 AND global_seq>$5 ORDER BY global_seq LIMIT $6`,
			c.reg.Service, namespace, names, id, after, replayBatch)
		if err != nil {
			return false, err
		}
		page, err := collectRows(rows, func(row ScanRow) (e event, err error) {
			return e, row.Scan(&e.seq, &e.at, &e.data, &e.packed)
		})
		if err != nil {
			return false, err
		}
		for _, e := range page {
			after = e.seq
			data, err := c.payload(ctx, e.seq, e.data, e.packed)
			if err != nil {
				return false, err
			}
			var doc map[string]json.RawMessage
			_ = json.Unmarshal(data, &doc)
			for _, raw := range doc {
				if isSealed(raw) {
					return c.sealedBefore(ctx, q, id, key, sealedWhen{seq: e.seq, at: e.at})
				}
			}
		}
		if len(page) < replayBatch {
			return false, nil
		}
	}
}
