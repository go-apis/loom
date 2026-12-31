package loom

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"
)

// ReplayCursor resumes the same namespace and aggregate within a sampling
// round. The zero value starts a new round at the current high-water mark.
type ReplayCursor struct {
	After   int64 `json:"after"`
	Through int64 `json:"through"`
}

// ReplaySampleOptions bounds a page of serial verifications. Zero Limit
// selects 8 streams (maximum 128). Zero MaxEvents selects 10,000 per stream.
type ReplaySampleOptions struct {
	Namespace, Aggregate string
	Limit, MaxEvents     int
	Cursor               ReplayCursor
}

// ReplayStatus describes a single stream comparison.
type ReplayStatus string

const (
	ReplayVerified         ReplayStatus = "verified"
	ReplayOnly             ReplayStatus = "replay_only"
	ReplayChangedHead      ReplayStatus = "changed_head"
	ReplayUnavailable      ReplayStatus = "unavailable"
	ReplayDrift            ReplayStatus = "drift"
	ReplayNondeterministic ReplayStatus = "nondeterminism"
	ReplayIncomplete       ReplayStatus = "incomplete_history"
	ReplayOverBudget       ReplayStatus = "over_budget"
)

// ReplayObservation identifies a stream by its first retained sequence.
// No identifiers from payloads, states, namespaces or error messages escape.
type ReplayObservation struct {
	First           int64        `json:"first"`
	Head            int64        `json:"head"`
	SnapshotVersion int          `json:"snapshot_version,omitempty"`
	Status          ReplayStatus `json:"status"`
}

// ReplaySample is one operator report and its continuation.
type ReplaySample struct {
	Streams []ReplayObservation `json:"streams"`
	Next    ReplayCursor        `json:"next"`
}

const replayScope = "service=$1 AND namespace=$2 AND aggregate_type=$3"
const replayStream = replayScope + " AND aggregate_id=$4"
const replayHead = "SELECT coalesce(max(global_seq),0) FROM loom_events WHERE " + replayStream

type replayCandidate struct {
	first int64
	id    uuid.UUID
}

// VerifyReplaySample reads a bounded page of streams. Next is zero at the end
// of the round. On a page-level error, retry with the original cursor.
func (c *Client) VerifyReplaySample(ctx context.Context, o ReplaySampleOptions) (ReplaySample, error) {
	a := c.reg.aggregateDef(o.Aggregate)
	if strings.TrimSpace(o.Namespace) == "" || a == nil || !a.VerifyReplay || a.NewState == nil {
		return ReplaySample{}, errors.New("loom: replay verification requires a namespace and an opted-in aggregate")
	}
	if o.Limit < 0 || o.Limit > 128 || o.MaxEvents < 0 || o.Cursor.After < 0 || o.Cursor.Through < o.Cursor.After {
		return ReplaySample{}, errors.New("loom: invalid replay sample bounds")
	}
	if o.Limit == 0 {
		o.Limit = 8
	}
	if o.MaxEvents == 0 {
		o.MaxEvents = 10000
	}
	if o.Cursor.Through == 0 {
		err := c.db.QueryRow(ctx, "SELECT coalesce(max(global_seq),0) FROM loom_events WHERE "+replayScope, c.reg.Service, o.Namespace, a.Name).Scan(&o.Cursor.Through)
		if err != nil {
			return ReplaySample{}, replayReadError(ctx)
		}
	}
	rows, err := c.db.Query(ctx, `SELECT e.global_seq, e.aggregate_id FROM loom_events e WHERE `+replayScope+`
		AND e.global_seq<=$4 AND e.global_seq>$5
		AND NOT EXISTS (SELECT 1 FROM loom_events prior WHERE prior.service=e.service
			AND prior.namespace=e.namespace AND prior.aggregate_type=e.aggregate_type
			AND prior.aggregate_id=e.aggregate_id AND prior.global_seq<e.global_seq)
		ORDER BY e.global_seq LIMIT $6`, c.reg.Service, o.Namespace, a.Name, o.Cursor.Through, o.Cursor.After, o.Limit+1)
	if err != nil {
		return ReplaySample{}, replayReadError(ctx)
	}
	defer rows.Close()
	var candidates []replayCandidate
	for rows.Next() {
		var v replayCandidate
		if err := rows.Scan(&v.first, &v.id); err != nil {
			return ReplaySample{}, replayReadError(ctx)
		}
		candidates = append(candidates, v)
	}
	if rows.Err() != nil {
		return ReplaySample{}, replayReadError(ctx)
	}
	rows.Close()
	page := ReplaySample{Streams: make([]ReplayObservation, 0, min(o.Limit, len(candidates)))}
	if len(candidates) > o.Limit {
		candidates = candidates[:o.Limit]
		page.Next = ReplayCursor{After: candidates[o.Limit-1].first, Through: o.Cursor.Through}
	}
	for _, v := range candidates {
		ob := ReplayObservation{First: v.first, Status: ReplayUnavailable}
		args := []any{c.reg.Service, o.Namespace, a.Name, v.id}
		c.verifyReplayStream(ctx, a, o, v.id, &ob)
		if ob.Head != 0 {
			var current int64
			if err := c.db.QueryRow(ctx, replayHead, args...).Scan(&current); err != nil {
				ob.Status = ReplayUnavailable
			} else if current != ob.Head {
				ob.Status = ReplayChangedHead
			}
		}
		if err := ctx.Err(); err != nil {
			return ReplaySample{}, err
		}
		page.Streams = append(page.Streams, ob)
	}
	return page, nil
}

func replayReadError(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return errors.New("loom: replay sample unavailable")
}

func (c *Client) verifyReplayStream(ctx context.Context, a *AggregateDef, o ReplaySampleOptions, id uuid.UUID, ob *ReplayObservation) {
	// Application folds, upcasts and codecs can panic with payload contents.
	defer func() {
		if recover() != nil {
			ob.Status = ReplayUnavailable
		}
	}()
	args := []any{c.reg.Service, o.Namespace, a.Name, id}
	tx, err := c.beginHistory(ctx)
	if err != nil {
		return
	}
	defer tx.Rollback(ctx)
	if err := tx.QueryRow(ctx, replayHead, args...).Scan(&ob.Head); err != nil {
		return
	}
	if ob.Head == 0 {
		ob.Status = ReplayChangedHead
		return
	}
	// Keys (including fork aliases) must reflect this transaction's view of
	// shreds. Never populate the serving client's caches or disk archive cache.
	r := &Client{reg: c.reg, pool: c.pool, keys: c.keys, archiveStore: c.archiveStore, deks: make(map[string]*dataKey), keyHomes: make(map[string]string)}
	if limit := c.ArchiveCacheStats().Limit; limit > 0 {
		r.archiveCache.init(limit, 0)
	}
	var stored []byte
	if a.SnapshotEvery > 0 {
		// One of another shape is not loaded either, so there is none to verify.
		err := tx.QueryRow(ctx, streamSnapshotSQL, append(args[:len(args):len(args)], snapshotShape(a, a.NewState()))...).Scan(&ob.SnapshotVersion, &stored)
		switch {
		case errors.Is(err, ErrNoRows):
		case err != nil:
			return
		case ob.SnapshotVersion <= 0:
			return
		default:
			stored, err = r.decryptFields(ctx, tx, o.Namespace, id, stored, a.StatePII, r.snapshotSealed(a.Name, o.Namespace, id, ob.SnapshotVersion))
			if err != nil {
				return
			}
			s := a.NewState()
			if err = json.Unmarshal(stored, s); err != nil {
				return
			}
			stored, err = replayDocument(s)
			if err != nil {
				return
			}
		}
	}
	first, status := r.replayOrigin(ctx, tx, a, args, ob, o.MaxEvents)
	if status != ReplayVerified {
		ob.Status = status
		return
	}
	second, status := r.replayOrigin(ctx, tx, a, args, ob, o.MaxEvents)
	switch {
	case status != ReplayVerified:
		ob.Status = status
	case !bytes.Equal(first.head, second.head) || !bytes.Equal(first.snapshot, second.snapshot):
		ob.Status = ReplayNondeterministic
	case stored == nil:
		ob.Status = ReplayOnly
	case !bytes.Equal(stored, first.snapshot):
		ob.Status = ReplayDrift
	default:
		ob.Status = ReplayVerified
	}
}

// Normalize object member order, including nested RawMessage fields which
// PostgreSQL jsonb can reorder. Preserve integer precision across both stores.
func replayDocument(s AggregateState) ([]byte, error) {
	raw, err := json.Marshal(s)
	if err != nil {
		return nil, err
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var doc any
	if err := d.Decode(&doc); err != nil {
		return nil, err
	}
	return json.Marshal(doc)
}

type replayDocuments struct{ head, snapshot []byte }

func (c *Client) replayOrigin(ctx context.Context, q querier, a *AggregateDef, args []any, ob *ReplayObservation, budget int) (replayDocuments, ReplayStatus) {
	state := a.NewState()
	var docs replayDocuments
	var after int64
	var version, read int
	base, err := c.baseline(ctx, q, a, args[1].(string), args[3].(uuid.UUID))
	var pending *RecordNotMigratedError
	switch {
	case errors.As(err, &pending):
		return docs, ReplayIncomplete
	case err != nil:
		return docs, ReplayUnavailable
	case base != nil:
		// the record's own events are in the baseline
		if json.Unmarshal(base.state, state) != nil ||
			q.QueryRow(ctx, replayHead+" AND version<=$5", append(args, base.version)...).Scan(&after) != nil {
			return docs, ReplayUnavailable
		}
		version = base.version
	}
	for after < ob.Head {
		if read == budget {
			return docs, ReplayOverBudget
		}
		events, err := c.queryEvents(ctx, q, `SELECT global_seq, namespace, aggregate_type, aggregate_id, version, type, schema_version, at,
			correlation_id, causation_id, actor, `+eventPayloadSQL+` FROM loom_events WHERE `+replayStream+`
			AND global_seq>$5 ORDER BY global_seq LIMIT $6`, append(args, after, min(replayBatch, budget-read))...)
		if err != nil {
			return docs, ReplayUnavailable
		}
		if len(events) == 0 {
			return docs, ReplayIncomplete
		}
		for _, e := range events {
			if ctx.Err() != nil {
				return docs, ReplayUnavailable
			}
			read++
			version++
			if version != e.Version {
				return docs, ReplayIncomplete
			}
			e, err = c.decodeEvent(ctx, e)
			if err != nil || state.Fold(e.Type, e.Data) != nil {
				return docs, ReplayUnavailable
			}
			after = e.GlobalSeq
			if version == ob.SnapshotVersion {
				docs.snapshot, err = replayDocument(state)
				if err != nil {
					return docs, ReplayUnavailable
				}
			}
		}
	}
	if ob.SnapshotVersion > version {
		return docs, ReplayIncomplete
	}
	docs.head, err = replayDocument(state)
	if err != nil {
		return docs, ReplayUnavailable
	}
	return docs, ReplayVerified
}

// WatchReplay verifies one page immediately, then waits interval after each
// synchronous delivery before starting the next. It starts a new round after
// delivering the final page. Cancellation or a delivery error stops the loop.
func (c *Client) WatchReplay(ctx context.Context, o ReplaySampleOptions, interval time.Duration, deliver func(ReplaySample) error) error {
	if interval <= 0 || deliver == nil {
		return errors.New("loom: replay watch requires a positive interval and report callback")
	}
	for {
		page, err := c.VerifyReplaySample(ctx, o)
		if err != nil {
			return err
		}
		if err := deliver(page); err != nil {
			return err
		}
		o.Cursor = page.Next
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(interval):
		}
	}
}
