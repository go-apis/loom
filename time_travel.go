package loom

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// HistoryRequest selects an aggregate instance or a projection's entity row.
// Sequence is an inclusive global sequence. With At set, it breaks ties at
// that instant. The resulting cut must be a prefix of the namespace's log.
type HistoryRequest struct {
	Namespace  string
	Aggregate  string
	Projection string
	ID         uuid.UUID
	At         time.Time
	Sequence   int64
}

// HistoricalState contains the last sequence contributing to this row,
// its aggregate version (aggregates only), and its redacted state document.
type HistoricalState struct {
	Sequence int64           `json:"sequence"`
	Version  int             `json:"version,omitempty"`
	State    json.RawMessage `json:"state"`
}

// InspectHistory folds committed events in a consistent database snapshot.
// ErrNoRows means no matching row existed in the retained log at the cut.
// Only local, single-producer entity projections with generated folds are
// supported. Role- and rule-protected models require a policy-aware reader.
func (c *Client) InspectHistory(ctx context.Context, r HistoryRequest) (HistoricalState, error) {
	if strings.TrimSpace(r.Namespace) == "" || r.ID == uuid.Nil || (r.Aggregate == "") == (r.Projection == "") || r.Sequence < 0 {
		return HistoricalState{}, errors.New("loom: history requires a namespace, row ID, nonnegative sequence and exactly one aggregate or projection")
	}
	var state EntityState
	var p *ProjectionDef
	var a *AggregateDef
	var pii, secret []string
	scope := "service=$1 AND namespace=$2 AND global_seq>$3 AND global_seq<=$4"
	args := []any{c.reg.Service, r.Namespace, int64(0), r.Sequence}
	if r.Aggregate != "" {
		a = c.reg.aggregateDef(r.Aggregate)
		if a == nil || a.NewState == nil {
			return HistoricalState{}, fmt.Errorf("loom: unknown aggregate %q", r.Aggregate)
		}
		if len(a.ReadAllow)+len(a.ReadRoles)+len(a.FieldAllow) > 0 {
			return HistoricalState{}, errors.New("loom: restricted aggregate history")
		}
		state = a.NewState()
		pii, secret = a.StatePII, a.StateSecret
		scope += " AND aggregate_type=$5 AND aggregate_id=$6"
		args = append(args, r.Aggregate, r.ID)
	} else {
		var err error
		p, err = c.historyProjection(r.Projection)
		if err != nil {
			return HistoricalState{}, err
		}
		state = p.NewState()
		pii = p.PII
		match, types := c.typeIn("type", 5, p.Events)
		scope += " AND " + match
		args = append(args, types)
	}

	tx, err := c.beginHistory(ctx)
	if err != nil {
		return HistoricalState{}, err
	}
	defer tx.Rollback(ctx)
	end := r.Sequence
	if !r.At.IsZero() {
		end, err = c.historyCut(ctx, tx, r)
		if err != nil {
			return HistoricalState{}, err
		}
		args[3] = end
	}
	if p != nil {
		if err := c.checkProjectionHistory(ctx, tx, r.Namespace, p, end); err != nil {
			return HistoricalState{}, err
		}
	}
	// Read keys and fork aliases from this snapshot. A serving client's
	// caches can predate a shred on another instance. Keep archive blocks
	// local to this inspection as well, including when a disk cache is enabled.
	reader := c.historyReader()
	// Assignment folds can copy an event field to the same-named state
	// field even when only the input declaration marks it as private.
	privateFields := make(map[string]bool)
	for _, field := range pii {
		privateFields[field] = true
	}
	query := fmt.Sprintf(`SELECT global_seq, namespace, aggregate_type, aggregate_id, version, type, schema_version, at,
		correlation_id, causation_id, actor, `+eventPayloadSQL+` FROM loom_events WHERE %s ORDER BY global_seq LIMIT %d`, scope, replayBatch)
	var result HistoricalState
	if a != nil && a.FormerRecord != nil {
		result, err = reader.historyBaseline(ctx, tx, a, r, end, state)
		if err != nil {
			return HistoricalState{}, err
		}
		args[2] = result.Sequence
		for _, field := range a.FormerRecord.StatePII {
			privateFields[field] = true
		}
	}
	for {
		events, err := reader.queryEvents(ctx, tx, query, args...)
		if err != nil {
			return HistoricalState{}, err
		}
		for _, event := range events {
			args[2] = event.GlobalSeq
			event, err = reader.decodeEvent(ctx, event)
			if err != nil {
				return HistoricalState{}, err
			}
			if p != nil {
				if p.EntityID(event) != r.ID {
					continue
				}
			} else {
				if event.Version != result.Version+1 {
					return HistoricalState{}, fmt.Errorf("loom: incomplete or unordered aggregate history at sequence %d", event.GlobalSeq)
				}
				result.Version = event.Version
			}
			for _, field := range reader.reg.eventDef(event.Type).PII {
				privateFields[field] = true
			}
			if err := state.Fold(event.Type, event.Data); err != nil {
				return HistoricalState{}, fmt.Errorf("loom: fold %s at sequence %d: %w", event.Type, event.GlobalSeq, err)
			}
			result.Sequence = event.GlobalSeq
		}
		if len(events) < replayBatch {
			break
		}
	}
	if result.Sequence == 0 {
		return HistoricalState{}, ErrNoRows
	}
	result.State, err = historyDocument(state, privateFields, secret)
	if err != nil {
		return HistoricalState{}, err
	}
	return result, nil
}

func (c *Client) historyReader() *Client {
	reader := &Client{
		reg: c.reg, pool: c.pool, keys: c.keys, archiveStore: c.archiveStore,
		deks: make(map[string]*dataKey), keyHomes: make(map[string]string),
	}
	if limit := c.ArchiveCacheStats().Limit; limit > 0 {
		reader.archiveCache.init(limit, 0)
	}
	return reader
}

func (c *Client) beginHistory(ctx context.Context) (Tx, error) {
	store := c.db
	if fixture, ok := store.(*workflowTestStorage); ok {
		store = fixture.store
	}
	if stepped, ok := store.(*steppedStorage); ok {
		return stepped.begin(ctx, func(ctx context.Context) (Tx, error) {
			if pool, ok := stepped.store.(*steppedPool); ok {
				return pool.beginTx(ctx, historyTx)
			}
			return beginSQLiteHistory(ctx, stepped.store)
		})
	}
	if c.pool != nil {
		tx, err := c.pool.BeginTx(ctx, historyTx)
		if err != nil {
			return nil, err
		}
		return &pgTx{tx: tx}, nil
	}
	return beginSQLiteHistory(ctx, store)
}

var historyTx = pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}

func beginSQLiteHistory(ctx context.Context, store Storage) (Tx, error) {
	tx, err := store.(*sqliteStorage).db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, translateSQLiteErr(err)
	}
	return &sqliteTx{tx: tx, state: &sqliteTxState{first: -1}}, nil
}

func (c *Client) historyCut(ctx context.Context, q querier, r HistoryRequest) (int64, error) {
	// Both stores retain microseconds. A fractional instant between stored
	// ticks includes every sequence at the preceding tick.
	at := r.At.UTC().Truncate(time.Microsecond)
	tie := r.Sequence
	if at.Before(r.At) {
		tie = math.MaxInt64
	}
	var last int64
	var firstExcluded *int64
	err := q.QueryRow(ctx, `SELECT coalesce(max(CASE WHEN at<$3 OR (at=$3 AND global_seq<=$4) THEN global_seq END),0),
		min(CASE WHEN at>$3 OR (at=$3 AND global_seq>$4) THEN global_seq END)
		FROM loom_events WHERE service=$1 AND namespace=$2`, c.reg.Service, r.Namespace, at, tie).Scan(&last, &firstExcluded)
	if err != nil {
		return 0, err
	}
	if firstExcluded != nil && *firstExcluded < last {
		return 0, errors.New("loom: out-of-order timestamps cross the history cut; select a sequence")
	}
	return last, nil
}

// historyBaseline starts an aggregate's history at the state its former record
// left it, if the cut takes in every event the record emitted. The record's
// row is not in the log, so what it was before that cannot be told. Sequence
// is the record's last event, 0 for a record that emitted none.
func (c *Client) historyBaseline(ctx context.Context, q querier, a *AggregateDef, r HistoryRequest, end int64, state EntityState) (HistoricalState, error) {
	base, err := c.baseline(ctx, q, a, r.Namespace, r.ID)
	if err != nil || base == nil {
		return HistoricalState{}, err
	}
	var last, cut int64
	if err := q.QueryRow(ctx, `SELECT coalesce(max(global_seq),0), coalesce(max(CASE WHEN global_seq<=$6 THEN global_seq END),0)
		FROM loom_events WHERE `+replayStream+` AND version<=$5`,
		c.reg.Service, r.Namespace, a.Name, r.ID, base.version, end).Scan(&last, &cut); err != nil {
		return HistoricalState{}, err
	}
	if cut == 0 && last > 0 {
		return HistoricalState{}, ErrNoRows
	}
	if cut < last || last > 0 && !r.At.IsZero() && r.At.Before(base.recordedAt) {
		return HistoricalState{}, fmt.Errorf("loom: %s was a record until version %d: its state at an earlier cut is not in the log", a.Name, base.version)
	}
	return HistoricalState{Sequence: last, Version: base.version}, json.Unmarshal(base.state, state)
}

// Subscriptions can skip versions. Check all event headers of participating
// aggregates, including their unsubscribed events, before reporting a row.
// Record writes can legitimately advance versions without emitting events.
func (c *Client) checkProjectionHistory(ctx context.Context, q querier, ns string, p *ProjectionDef, end int64) error {
	var aggregates []string
	for _, a := range c.reg.Aggregates {
		aggregates = append(aggregates, a.Name)
	}
	owners, names := c.typeIn("aggregate_type", 4, aggregates)
	subscribed, types := c.typeIn("type", 5, p.Events)
	gaps := "(min(version)<>1 OR count(*)<>max(version))"
	if slices.ContainsFunc(c.reg.Aggregates, func(a *AggregateDef) bool { return a.FormerRecord != nil }) {
		base := `coalesce((SELECT b.version FROM loom_baselines b WHERE b.service=$1 AND b.namespace=$2
			AND b.aggregate_type=loom_events.aggregate_type AND b.aggregate_id=loom_events.aggregate_id),0)`
		gaps = "sum(CASE WHEN version>" + base + " THEN 1 ELSE 0 END)<>CASE WHEN max(version)>" + base + " THEN max(version)-" + base + " ELSE 0 END"
	}
	var gap bool
	err := q.QueryRow(ctx, `SELECT EXISTS (
		SELECT 1 FROM loom_events WHERE service=$1 AND namespace=$2 AND global_seq<=$3 AND `+owners+`
		GROUP BY aggregate_type,aggregate_id
		HAVING `+gaps+`
		AND max(CASE WHEN `+subscribed+` THEN 1 ELSE 0 END)=1)`,
		c.reg.Service, ns, end, names, types).Scan(&gap)
	if err != nil {
		return err
	}
	if gap {
		return errors.New("loom: incomplete projection input history")
	}
	return nil
}

func (c *Client) historyProjection(name string) (*ProjectionDef, error) {
	p, err := c.localEntityProjection(name)
	if err == nil && p.Fold != nil {
		return nil, errors.New("loom: history requires a generated entity fold")
	}
	return p, err
}

func (c *Client) localEntityProjection(name string) (*ProjectionDef, error) {
	var found *ProjectionDef
	for _, p := range c.reg.Projections {
		if p.Name == name {
			if found != nil {
				return nil, fmt.Errorf("loom: ambiguous projection %q", name)
			}
			found = p
		}
	}
	if found == nil {
		return nil, fmt.Errorf("loom: unknown projection %q", name)
	}
	if len(found.EntityReadRoles)+len(found.EntityReadAllow)+len(found.EntityFieldAllow) > 0 {
		return nil, fmt.Errorf("loom: restricted projection history: %s", name)
	}
	if found.Entity == "" || found.EntityID == nil || found.NewState == nil || len(found.Events) == 0 {
		return nil, fmt.Errorf("loom: expected an unrestricted entity projection: %s", name)
	}
	for _, other := range c.reg.Projections {
		if other != found && other.Entity == found.Entity {
			return nil, fmt.Errorf("loom: multiple projections write %s", found.Entity)
		}
	}
	for _, name := range found.Events {
		if e := c.reg.eventDef(name); e == nil || e.Service != "" {
			return nil, fmt.Errorf("loom: history requires a local declared event: %s", name)
		}
	}
	return found, nil
}

func historyDocument(state EntityState, pii map[string]bool, secret []string) (json.RawMessage, error) {
	raw, err := json.Marshal(state)
	if err != nil {
		return nil, err
	}
	if len(pii)+len(secret) == 0 {
		return raw, nil
	}
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, err
	}
	for field := range pii {
		if !contains(secret, field) {
			delete(doc, field)
		}
	}
	return json.Marshal(RedactSecrets(doc, secret))
}
