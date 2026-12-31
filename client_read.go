package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// Record reads a state-of-record object (nil if absent), decoded into the
// generated state type.
func (c *Client) Record(ctx context.Context, record, namespace string, id uuid.UUID) (any, error) {
	return c.record(ctx, c.db, record, namespace, id)
}

// record is Record on q: the pool, or a unit of work's transaction.
func (c *Client) record(ctx context.Context, q querier, record, namespace string, id uuid.UUID) (any, error) {
	state, _, err := c.recordVersion(ctx, q, record, namespace, id)
	return state, err
}

// recordVersion is record with the row's version, 0 if absent.
func (c *Client) recordVersion(ctx context.Context, q querier, record, namespace string, id uuid.UUID) (any, int, error) {
	for _, rec := range c.reg.Records {
		if rec.Name != record {
			continue
		}
		var data []byte
		var version int
		var updated time.Time
		err := q.QueryRow(ctx, `
			SELECT version, data, updated_at FROM loom_records
			WHERE service=$1 AND namespace=$2 AND record_type=$3 AND id=$4`,
			c.reg.Service, namespace, record, id).Scan(&version, &data, &updated)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, 0, nil
		}
		if err != nil {
			return nil, 0, err
		}
		if data, err = c.decryptFields(ctx, q, namespace, id, data, rec.StatePII, sealedWhen{at: updated}); err != nil {
			return nil, 0, err
		}
		state := rec.NewState()
		if err := json.Unmarshal(data, state); err != nil {
			return nil, 0, err
		}
		return state, version, nil
	}
	return nil, 0, fmt.Errorf("loom: unknown record %s", record)
}

// Load folds and returns an aggregate's current state and version, outside
// any unit of work (for queries and the console).
func (c *Client) Load(ctx context.Context, aggregate, namespace string, id uuid.UUID) (state AggregateState, version int, err error) {
	agg := c.reg.aggregateDef(aggregate)
	if agg == nil {
		return nil, 0, fmt.Errorf("loom: unknown aggregate %s", aggregate)
	}
	p := c.perf()
	var start time.Time
	if p != nil {
		start = time.Now()
	}
	if c.cacheAggregates[agg.Name] {
		state, version, err = c.cachedLoad(ctx, agg, namespace, id)
	} else {
		state, version, err = c.loadState(ctx, c.db, agg, namespace, id)
	}
	if p != nil && err == nil {
		p.workload(agg.Name, PerfWorkload{Loads: 1, LoadMS: float64(time.Since(start)) / float64(time.Millisecond)})
	}
	return state, version, err
}

// load is Load on q: the pool, or a unit of work's transaction.
func (c *Client) load(ctx context.Context, q querier, aggregate, namespace string, id uuid.UUID) (AggregateState, int, error) {
	for _, agg := range c.reg.Aggregates {
		if agg.Name == aggregate {
			return c.loadState(ctx, q, agg, namespace, id)
		}
	}
	return nil, 0, fmt.Errorf("loom: unknown aggregate %s", aggregate)
}

// entityDef is how the rows of an entity decode: its projection, or for a
// @table aggregate, whose rows the commands write, a def with its state only.
func (c *Client) entityDef(entity string) (*ProjectionDef, error) {
	for _, p := range c.reg.Projections {
		if p.Entity == entity {
			return p, nil
		}
	}
	if table := c.tables[entity]; table != nil && table.agg != nil {
		newState := table.agg.NewState
		return &ProjectionDef{Entity: entity, NewState: func() EntityState { return newState() }}, nil
	}
	return nil, fmt.Errorf("loom: no projection or @table aggregate maintains entity %s", entity)
}

// Entity returns a read-model row (nil if absent), decoded into the
// projection's generated state type. For a @table aggregate it is the
// aggregate's row, decoded into its state type without the @pii fields,
// which the table does not hold.
func (c *Client) Entity(ctx context.Context, entity, namespace string, id uuid.UUID) (EntityState, error) {
	if e := c.cacheEntities[entity]; e != nil {
		out, err := c.reuseEntities(ctx, e, namespace, []uuid.UUID{id})
		return out[id], err
	}
	return c.entity(ctx, c.db, entity, namespace, id)
}

// entity is Entity on q: the pool, or a unit of work's transaction.
func (c *Client) entity(ctx context.Context, q querier, entity, namespace string, id uuid.UUID) (EntityState, error) {
	proj, err := c.entityDef(entity)
	if err != nil {
		return nil, err
	}
	var data []byte
	var updated time.Time
	if table := c.tables[entity]; table != nil {
		err = q.QueryRow(ctx, table.selectDoc, c.reg.Service, namespace, id).Scan(&data)
	} else {
		err = q.QueryRow(ctx, `
			SELECT data, updated_at FROM loom_entities
			WHERE service=$1 AND namespace=$2 AND entity_type=$3 AND id=$4`,
			c.reg.Service, namespace, entity, id).Scan(&data, &updated)
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if c.tables[entity] == nil { // @table excludes @pii by validation
		if data, err = c.decryptFields(ctx, q, namespace, id, data, proj.PII, sealedWhen{at: updated}); err != nil {
			return nil, err
		}
	}
	state := proj.NewState()
	if err := json.Unmarshal(data, state); err != nil {
		return nil, err
	}
	return state, nil
}

// Entities is the batched Entity: one query for many read-model rows, or
// rows of a @table aggregate (SQLite takes 512 ids to a query).
// Ids that have no row are simply absent from the result — callers
// treat a missing key as the same null edge Entity's (nil, nil) means.
func (c *Client) Entities(ctx context.Context, entity, namespace string, ids []uuid.UUID) (map[uuid.UUID]EntityState, error) {
	if len(ids) == 0 {
		return map[uuid.UUID]EntityState{}, nil
	}
	if e := c.cacheEntities[entity]; e != nil {
		return c.reuseEntities(ctx, e, namespace, ids)
	}
	proj, err := c.entityDef(entity)
	if err != nil {
		return nil, err
	}
	return c.readEntities(ctx, proj, namespace, ids, nil)
}

func (c *Client) readEntities(ctx context.Context, proj *ProjectionDef, namespace string, ids []uuid.UUID, retain func(uuid.UUID, []byte)) (map[uuid.UUID]EntityState, error) {
	out := make(map[uuid.UUID]EntityState)
	size := len(ids)
	if c.pool == nil {
		size = 512
	}
	for batch := range slices.Chunk(ids, size) {
		if err := c.entityBatch(ctx, proj, namespace, batch, out, retain); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (c *Client) entityBatch(ctx context.Context, proj *ProjectionDef, namespace string, ids []uuid.UUID, out map[uuid.UUID]EntityState, retain func(uuid.UUID, []byte)) error {
	entity := proj.Entity
	var rows Rows
	var err error
	table := c.tables[entity]
	if c.pool == nil {
		data, marshalErr := json.Marshal(ids)
		if marshalErr != nil {
			return marshalErr
		}
		if table != nil {
			rows, err = c.db.Query(ctx, fmt.Sprintf(`SELECT id,%s FROM %s WHERE service=$1 AND namespace=$2 AND id IN (SELECT value FROM json_each($3))`, sqliteTableDoc(table.def), quoteIdent(table.def.Name)), c.reg.Service, namespace, string(data))
		} else {
			rows, err = c.db.Query(ctx, `SELECT id,data,updated_at FROM loom_entities
 WHERE service=$1 AND namespace=$2 AND entity_type=$3 AND id IN (SELECT value FROM json_each($4))`, c.reg.Service, namespace, entity, string(data))
		}
	} else if table != nil {
		rows, err = c.db.Query(ctx, fmt.Sprintf(
			`SELECT id, %s FROM %s t
			 WHERE service=$1 AND namespace=$2 AND id = ANY($3)`, tableDoc(table.agg != nil), table.def.Name),
			c.reg.Service, namespace, ids)
	} else {
		rows, err = c.db.Query(ctx, `
			SELECT id, data, updated_at FROM loom_entities
			WHERE service=$1 AND namespace=$2 AND entity_type=$3 AND id = ANY($4)`,
			c.reg.Service, namespace, entity, ids)
	}
	if err != nil {
		return err
	}
	defer rows.Close()
	type row struct {
		id      uuid.UUID
		data    []byte
		updated time.Time
	}
	var found []row
	for rows.Next() {
		var r row
		into := []any{&r.id, &r.data, &r.updated}
		if table != nil { // no @pii, so nobody asks when
			into = into[:2]
		}
		if err := rows.Scan(into...); err != nil {
			return err
		}
		found = append(found, r)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	// decrypt with the rows closed: a key read with them open would take
	// a second pooled connection while holding the first (see readLog)
	rows.Close()

	for _, r := range found {
		data := r.data
		if c.tables[entity] == nil { // @table excludes @pii by validation
			if data, err = c.decryptFields(ctx, c.db, namespace, r.id, data, proj.PII, sealedWhen{at: r.updated}); err != nil {
				return err
			}
		}
		if retain != nil {
			retain(r.id, data)
		}
		state := proj.NewState()
		if err := json.Unmarshal(data, state); err != nil {
			return err
		}
		out[r.id] = state
	}
	return nil
}
