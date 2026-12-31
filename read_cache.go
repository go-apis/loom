package loom

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// CacheConfig opts public read models into revision-validated reuse.
// MaxBytes bounds the encoded bytes retained by each enabled in-memory
// state cache independently (default 32 MiB). TTL defaults to five minutes.
type CacheConfig struct {
	ArchiveDisk ArchiveDiskConfig
	// Aggregates selects deterministic, JSON-round-trippable states for Load.
	Aggregates []string
	// Entities selects entity names for Entity and Entities. Migrate installs
	// revision tracking for their document or typed projection tables.
	Entities []string
	MaxBytes int64
	TTL      time.Duration
}

func (p CacheConfig) validate(r *Registry) (map[string]bool, error) {
	if p.MaxBytes < 0 || p.TTL < 0 {
		return nil, errors.New("loom: negative read cache size or TTL")
	}
	if len(p.Aggregates) == 0 {
		return nil, nil
	}
	names := make(map[string]bool)
	for _, name := range p.Aggregates {
		a := r.aggregateDef(name)
		if a == nil {
			return nil, fmt.Errorf("loom: unknown cache aggregate %q", name)
		}
		if a.SnapshotEvery != 0 || len(a.StatePII)+len(a.StateSecret) != 0 {
			return nil, fmt.Errorf("loom: cache requires plain, unsnapshotted state for %q", name)
		}
		names[name] = true
	}
	return names, nil
}

type CacheReport struct {
	Entities   ArchiveCacheStats `json:"entities"`
	Disk       ArchiveCacheStats `json:"disk"`
	Archives   ArchiveCacheStats `json:"archives"`
	Aggregates ArchiveCacheStats `json:"aggregates"`
}

// CacheStats returns client-local totals without identifiers or state data.
func (c *Client) CacheStats() CacheReport {
	return CacheReport{Entities: c.entityCache.snapshot(), Disk: c.archiveDisk.snapshot(), Archives: c.ArchiveCacheStats(), Aggregates: c.stateCache.snapshot()}
}

// ClearAggregateCache drops the retained states. In-flight loads may refill it.
func (c *Client) ClearAggregateCache() { c.stateCache.clear() }

type foldSource struct {
	last      int64
	protected bool
	// each, when set, folds the stream from its baseline or first event,
	// whatever its snapshot, and sees the state at every version on the way.
	each func(state AggregateState, version int) error
	old  bool  // folded from a snapshot of v0.223.0 (foldState); protected then too
	shut error // what Loom's own decryption answered if that failed, as it is and not wrapped (foldStateOnce)
}

// Every public read checks the authoritative stream head. global_seq is a
// database-wide primary key, never rewound by Reset. Unlike a stream version
// it changes on delete/recreate, even if the new stream is also version one.
func (c *Client) cachedLoad(ctx context.Context, a *AggregateDef, ns string, id uuid.UUID) (AggregateState, int, error) {
	var seq int64
	var version int
	err := c.db.QueryRow(ctx, `SELECT global_seq, version FROM loom_events
  WHERE service=$1 AND namespace=$2 AND aggregate_type=$3 AND aggregate_id=$4
  ORDER BY version DESC LIMIT 1`, c.reg.Service, ns, a.Name, id).Scan(&seq, &version)
	if errors.Is(err, pgx.ErrNoRows) {
		if a.FormerRecord != nil { // its state needs no event
			return c.loadState(ctx, c.db, a, ns, id)
		}
		return a.NewState(), 0, nil
	}
	if err != nil {
		return nil, 0, err
	}
	var key [32]byte
	binary.BigEndian.PutUint64(key[:], uint64(seq))
	if raw := c.stateCache.get(key, true); raw != nil {
		copy := a.NewState()
		if json.Unmarshal(raw, copy) == nil {
			return copy, version, nil
		}
	}
	var src foldSource
	state, v, err := c.foldState(ctx, c.db, a, ns, id, &src)
	// A concurrent writer may have changed the stream between the two reads.
	// Never associate a fold with an earlier version or a pre-delete head.
	if err == nil && v == version && src.last == seq && !src.protected {
		if raw, e := json.Marshal(state); e == nil && int64(len(raw)) <= c.stateCache.stats.Limit {
			clone := a.NewState()
			if json.Unmarshal(raw, clone) == nil && reflect.DeepEqual(state, clone) {
				c.stateCache.put(key, raw)
			}
		}
	}
	return state, v, err
}
