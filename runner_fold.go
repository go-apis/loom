package loom

import (
	"context"
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// foldEvents folds the projection's subscribed events of a batch into
// the read model inside tx. On failure it returns the index of the event
// that failed alongside the error.
func (c *Client) foldEvents(ctx context.Context, tx Tx, p *ProjectionDef, events []*Event) (int, error) {
	return c.foldEventsAs(ctx, tx, p, events, c.reg.Service)
}

// foldEventsAs is foldEvents writing the read-model rows under service:
// this service's own rows, or an online rebuild's shadow rows
// (rebuild_online.go). Data keys stay this service's either way.
func (c *Client) foldEventsAs(ctx context.Context, tx Tx, p *ProjectionDef, events []*Event, service string) (_ int, err error) {
	// The rows are sealed with the key that the events were opened with, or not
	// at all: buffered events can be older than a shred.
	ctx, use := c.trackKeys(ctx)
	defer func() {
		if err != nil && use.lost() { // as it is, so that nobody has to ask an error that can be the service's
			err = errKeyReplaced
		}
	}()
	for i, evt := range events {
		if evt.key != nil && contains(p.Events, evt.Type) && !use.use(evt.Namespace, evt.AggregateID, evt.key) {
			return i, errKeyReplaced
		}
	}
	table := c.tables[p.Entity] // @table: typed columns, not the doc store
	if table == nil {
		return c.foldEventsBatched(ctx, tx, p, events, service)
	}
	return c.foldTableEventsBatched(ctx, tx, p, table, events, service)
}

// foldEventsBatched folds a batch into the doc store with one read and
// one write, not two round trips per event: it reads (and locks) every
// row the batch touches at once, folds the events into them in order in
// memory, and writes each changed row once. A fold that fails answers
// its event's index with nothing written, as the per-event fold did; a
// write that fails answers 0, the batch's first event, since one
// statement wrote them all.
func (c *Client) foldEventsBatched(ctx context.Context, tx Tx, p *ProjectionDef, events []*Event, service string) (int, error) {
	type key struct {
		ns string
		id uuid.UUID
	}
	type step struct {
		i   int
		evt *Event
		k   key
	}
	var (
		steps []step
		keys  []key
		seen  = map[key]bool{}
	)
	for i, evt := range events {
		if !contains(p.Events, evt.Type) {
			continue
		}
		// decode only what this projection subscribes to, into a copy:
		// the batch is shared with every other runner on this instance
		evt, err := c.decodeEvent(ctx, evt)
		if err != nil {
			return i, errorf("projection %s at seq %d (%s): %w", p.Name, events[i].GlobalSeq, events[i].Type, err)
		}
		k := key{evt.Namespace, p.EntityID(evt)}
		steps = append(steps, step{i, evt, k})
		if !seen[k] {
			seen[k] = true
			keys = append(keys, k)
		}
	}
	if len(steps) == 0 {
		return 0, nil
	}
	nss := make([]string, len(keys))
	ids := make([]uuid.UUID, len(keys))
	for j, k := range keys {
		nss[j], ids[j] = k.ns, k.id
	}
	var rows Rows
	var err error
	if c.pool == nil {
		rows, err = sqliteFoldKeys(ctx, tx, service, p.Entity, nss, ids)
	} else {
		rows, err = tx.Query(ctx, `
		SELECT e.namespace, e.id, e.data, e.updated_at FROM loom_entities e
		JOIN unnest($3::text[], $4::uuid[]) AS want(namespace, id) USING (namespace, id)
		WHERE e.service=$1 AND e.entity_type=$2
		ORDER BY e.namespace, e.id
		FOR UPDATE OF e`,
			service, p.Entity, nss, ids)
	}
	if err != nil {
		return steps[0].i, err
	}
	type row struct {
		data    []byte
		updated time.Time
	}
	stored := map[key]row{}
	for rows.Next() {
		var k key
		var r row
		if err := rows.Scan(&k.ns, &k.id, &r.data, &r.updated); err != nil {
			rows.Close()
			return steps[0].i, err
		}
		stored[k] = r
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return steps[0].i, err
	}
	states := map[key]EntityState{}
	for _, st := range steps {
		state, ok := states[st.k]
		if !ok {
			state = p.NewState()
			if r, found := stored[st.k]; found {
				data, err := c.decryptFields(ctx, tx, st.k.ns, st.k.id, r.data, p.PII, sealedWhen{at: r.updated})
				if err != nil {
					return st.i, errorf("projection %s at seq %d (%s): entity %s/%s: %w", p.Name, st.evt.GlobalSeq, st.evt.Type, p.Entity, st.k.id, err)
				}
				if err := json.Unmarshal(data, state); err != nil {
					return st.i, errorf("projection %s at seq %d (%s): entity %s/%s: %w", p.Name, st.evt.GlobalSeq, st.evt.Type, p.Entity, st.k.id, err)
				}
			}
			states[st.k] = state
		}
		var ferr error
		if p.Fold != nil { // @fold: the hand-written fold
			ferr = p.Fold(state, st.evt)
		} else {
			ferr = state.Fold(st.evt.Type, st.evt.Data)
		}
		if ferr != nil {
			return st.i, errorf("projection %s at seq %d (%s): fold: %w", p.Name, st.evt.GlobalSeq, st.evt.Type, ferr)
		}
	}
	docs := make([]string, len(keys))
	for j, k := range keys {
		out, err := json.Marshal(states[k])
		if err != nil {
			return steps[0].i, err
		}
		if out, err = c.encryptFields(ctx, tx, k.ns, k.id, out, p.PII); err != nil {
			return steps[0].i, err
		}
		docs[j] = string(out)
	}
	if c.pool == nil {
		return steps[0].i, sqliteWriteDocs(ctx, tx, service, p.Entity, nss, ids, docs)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO loom_entities (service, namespace, entity_type, id, data, updated_at)
		SELECT $1, w.namespace, $2, w.id, w.data::jsonb, now()
		FROM unnest($3::text[], $4::uuid[], $5::text[]) AS w(namespace, id, data)
		ON CONFLICT (service, namespace, entity_type, id)
		DO UPDATE SET data = EXCLUDED.data, updated_at = now()`,
		service, p.Entity, nss, ids, docs); err != nil {
		return steps[0].i, err
	}
	return 0, nil
}

// foldTableEventsBatched is the @table twin of foldEventsBatched: one read
// and one write for the whole batch, not two round trips per event. It
// reads (and locks) every row the batch touches at once via
// table.selectBatch, folds the events into them in order in memory, then
// writes every changed row in one statement via table.upsertBatch. A
// @table excludes @pii by validation, so no decrypt/encrypt rides along,
// unlike the doc-store batch. A fold that fails answers its event's index
// with nothing written, as the per-event fold did; a write that fails
// answers the batch's first folded event, since one statement wrote them
// all.
func (c *Client) foldTableEventsBatched(ctx context.Context, tx Tx, p *ProjectionDef, table *tableSQL, events []*Event, service string) (int, error) {
	type key struct {
		ns string
		id uuid.UUID
	}
	type step struct {
		i   int
		evt *Event
		k   key
	}
	var (
		steps   []step
		keys    []key
		firstOf = map[key]int{}
	)
	for i, evt := range events {
		if !contains(p.Events, evt.Type) {
			continue
		}
		// decode only what this projection subscribes to, into a copy:
		// the batch is shared with every other runner on this instance
		evt, err := c.decodeEvent(ctx, evt)
		if err != nil {
			return i, errorf("projection %s at seq %d (%s): %w", p.Name, events[i].GlobalSeq, events[i].Type, err)
		}
		k := key{evt.Namespace, p.EntityID(evt)}
		steps = append(steps, step{i, evt, k})
		if _, ok := firstOf[k]; !ok {
			firstOf[k] = i
			keys = append(keys, k)
		}
	}
	if len(steps) == 0 {
		return 0, nil
	}
	nss := make([]string, len(keys))
	ids := make([]uuid.UUID, len(keys))
	for j, k := range keys {
		nss[j], ids[j] = k.ns, k.id
	}
	keyArgs, err := table.batchArgs(service, nss, ids)
	if err != nil {
		return steps[0].i, err
	}
	rows, err := tx.Query(ctx, table.selectBatch, keyArgs...)
	if err != nil {
		return steps[0].i, err
	}
	stored := map[key][]byte{}
	for rows.Next() {
		var (
			k    key
			data []byte
		)
		if err := rows.Scan(&k.ns, &k.id, &data); err != nil {
			rows.Close()
			return steps[0].i, err
		}
		stored[k] = data
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return steps[0].i, err
	}
	states := map[key]EntityState{}
	for _, st := range steps {
		state, ok := states[st.k]
		if !ok {
			state = p.NewState()
			if data, found := stored[st.k]; found {
				if err := json.Unmarshal(data, state); err != nil {
					return st.i, errorf("projection %s at seq %d (%s): entity %s/%s: %w", p.Name, st.evt.GlobalSeq, st.evt.Type, p.Entity, st.k.id, err)
				}
			}
			states[st.k] = state
		}
		var ferr error
		if p.Fold != nil { // @fold: the hand-written fold
			ferr = p.Fold(state, st.evt)
		} else {
			ferr = state.Fold(st.evt.Type, st.evt.Data)
		}
		if ferr != nil {
			return st.i, errorf("projection %s at seq %d (%s): fold: %w", p.Name, st.evt.GlobalSeq, st.evt.Type, ferr)
		}
	}
	if table.sqlite {
		// in-process SQLite has no round trip to save: one upsert per
		// changed row, through the same binding as the aggregate mirror
		for _, k := range keys {
			args, err := table.upsertArgs(service, k.ns, k.id, states[k])
			if err != nil {
				return firstOf[k], errorf("projection %s: entity %s/%s: %w", p.Name, p.Entity, k.id, err)
			}
			if _, err := tx.Exec(ctx, table.upsert, args...); err != nil {
				return steps[0].i, err
			}
		}
		return 0, nil
	}
	rowsOut := make([]map[string]any, len(keys))
	for j, k := range keys {
		row := map[string]any{"namespace": k.ns, "id": k.id}
		for ci, v := range table.def.Values(states[k]) {
			// JSONValue answers a marshal failure as the value itself
			// (loom.go): bound straight to pgx it fails the write loudly;
			// marshaled through our own json.Marshal below it would
			// otherwise silently encode as "{}" instead
			if verr, ok := v.(error); ok {
				return firstOf[k], errorf("projection %s: entity %s/%s: %w", p.Name, p.Entity, k.id, verr)
			}
			row[table.def.Columns[ci].Name] = v
		}
		rowsOut[j] = row
	}
	batch, err := json.Marshal(rowsOut)
	if err != nil {
		return steps[0].i, err
	}
	if _, err := tx.Exec(ctx, table.upsertBatch, service, string(batch)); err != nil {
		return steps[0].i, err
	}
	return 0, nil
}
