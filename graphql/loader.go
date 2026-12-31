package graphql

import (
	"context"
	"sync"

	"github.com/google/uuid"
	gql "github.com/graphql-go/graphql"

	"github.com/go-apis/loom"
)

// entityReader is what the join loader needs from a service client —
// an interface so tests can count calls.
type entityReader interface {
	Entity(ctx context.Context, entity, namespace string, id uuid.UUID) (loom.EntityState, error)
	Entities(ctx context.Context, entity, namespace string, ids []uuid.UUID) (map[uuid.UUID]loom.EntityState, error)
	QueryEntities(ctx context.Context, entity string, q loom.Query) ([]loom.Row, error)
	QueryEntityGroups(ctx context.Context, entity, via string, values []string, q loom.Query) (map[string][]loom.Row, error)
}

// loader memoizes and batches join lookups within one query execution.
// Single joins don't read when resolved: they enqueue their key in the
// open batch for (client, entity, namespace) and hand graphql-go a thunk.
// graphql-go resolves every sibling field before forcing thunks
// (breadth-first), so the first forced thunk reads the whole batch of
// distinct keys with one Client.Entities call. List joins do the same
// per (client, entity, namespace, via) with one Client.QueryEntityGroups
// call. Cyclic declared joins and lists sharing a foreign key also hit
// the memo instead of re-reading.
//
// It lives exactly one gql.Do call, or one look of a subscription at its
// joins (joinPlan.read) — never in a subscription's own context, where a memo
// would serve stale rows across ticks. Errors are not
// memoized, so a transient failure on one field doesn't poison a later
// retry.
type loader struct {
	roots   map[rootKey]any
	mu      sync.Mutex
	singles map[singleKey]loom.EntityState
	open    map[groupKey]*batch
	lists   map[listKey][]loom.Row
	listsOn map[listGroup]*listBatch
	shown   map[ruledField]*shownBatch // row_rules.go
}

// listGroup is the batching unit for list joins: one QueryEntityGroups
// read covers every pending parent value of the group.
type listGroup struct {
	reader entityReader
	entity string
	ns     string
	via    string
}

// listBatch is one pending QueryEntityGroups read.
type listBatch struct {
	once   sync.Once
	values []string
	has    map[string]bool
	res    map[string][]loom.Row
	errs   map[string]error // per value; set only when the batch read failed
}

type groupKey struct {
	reader entityReader
	entity string
	ns     string
}

type singleKey struct {
	groupKey
	id uuid.UUID
}

type listKey struct {
	reader entityReader
	entity string
	ns     string
	via    string
	value  string
}

// batch is one pending Entities read. It accepts keys until it is forced.
type batch struct {
	once sync.Once
	ids  []uuid.UUID
	has  map[uuid.UUID]bool
	res  map[uuid.UUID]loom.EntityState
	errs map[uuid.UUID]error // per key; set only when the batch read failed
}

type loaderCtxKey struct{}

func withLoader(ctx context.Context) context.Context {
	return context.WithValue(ctx, loaderCtxKey{}, &loader{
		singles: map[singleKey]loom.EntityState{},
		open:    map[groupKey]*batch{},
		lists:   map[listKey][]loom.Row{},
		listsOn: map[listGroup]*listBatch{},
	})
}

func loaderFrom(ctx context.Context) *loader {
	l, _ := ctx.Value(loaderCtxKey{}).(*loader)
	return l
}

// entity reads one row through the memo, immediately.
func (l *loader) entity(ctx context.Context, r entityReader, entity, ns string, id uuid.UUID) (loom.EntityState, error) {
	return l.enqueue(ctx, r, entity, ns, id)()
}

// enqueue adds id to its group's open batch and returns a thunk that
// yields its row. A missing row yields (nil, nil) — the null edge.
func (l *loader) enqueue(ctx context.Context, r entityReader, entity, ns string, id uuid.UUID) func() (loom.EntityState, error) {
	g := groupKey{r, entity, ns}
	l.mu.Lock()
	defer l.mu.Unlock()
	if state, ok := l.singles[singleKey{g, id}]; ok {
		return func() (loom.EntityState, error) { return state, nil }
	}
	b := l.open[g]
	if b == nil {
		b = &batch{has: map[uuid.UUID]bool{}}
		l.open[g] = b
	}
	if !b.has[id] {
		b.has[id] = true
		b.ids = append(b.ids, id)
	}
	return func() (loom.EntityState, error) {
		b.once.Do(func() { l.flush(ctx, g, b) })
		if err := b.errs[id]; err != nil {
			return nil, err
		}
		return b.res[id], nil
	}
}

// flush closes b to new keys and reads it. If the batched read fails,
// each key is retried alone so one bad row only errors its own fields.
func (l *loader) flush(ctx context.Context, g groupKey, b *batch) {
	l.mu.Lock()
	if l.open[g] == b {
		delete(l.open, g)
	}
	l.mu.Unlock()
	res, err := g.reader.Entities(ctx, g.entity, g.ns, b.ids)
	if err != nil {
		res = map[uuid.UUID]loom.EntityState{}
		b.errs = map[uuid.UUID]error{}
		for _, id := range b.ids {
			if len(b.ids) == 1 || ctx.Err() != nil {
				b.errs[id] = err
				continue
			}
			state, err := g.reader.Entity(ctx, g.entity, g.ns, id)
			if err != nil {
				b.errs[id] = err
			} else if state != nil {
				res[id] = state
			}
		}
	}
	b.res = res
	l.mu.Lock()
	for _, id := range b.ids {
		if b.errs[id] == nil {
			l.singles[singleKey{g, id}] = res[id] // nil: memoized missing row
		}
	}
	l.mu.Unlock()
}

// list reads a filtered child list through the memo, immediately.
func (l *loader) list(ctx context.Context, r entityReader, entity, ns, via, value string) ([]loom.Row, error) {
	return l.enqueueList(ctx, r, entity, ns, via, value)()
}

// listQuery is the single-parent read a list join stands for: the
// children whose via field equals value, QueryEntities' defaults intact.
func listQuery(ns, via, value string) loom.Query {
	return loom.Query{Namespace: ns, Filters: []loom.Filter{{Field: via, Value: value}}}
}

// enqueueList adds value to its group's open list batch and returns a
// thunk yielding that parent's children.
func (l *loader) enqueueList(ctx context.Context, r entityReader, entity, ns, via, value string) func() ([]loom.Row, error) {
	g := listGroup{r, entity, ns, via}
	l.mu.Lock()
	defer l.mu.Unlock()
	if rows, ok := l.lists[listKey{r, entity, ns, via, value}]; ok {
		return func() ([]loom.Row, error) { return rows, nil }
	}
	b := l.listsOn[g]
	if b == nil {
		b = &listBatch{has: map[string]bool{}}
		l.listsOn[g] = b
	}
	if !b.has[value] {
		b.has[value] = true
		b.values = append(b.values, value)
	}
	return func() ([]loom.Row, error) {
		b.once.Do(func() { l.flushList(ctx, g, b) })
		if err := b.errs[value]; err != nil {
			return nil, err
		}
		return b.res[value], nil
	}
}

// flushList closes b and reads it with one QueryEntityGroups call. If
// that fails, each value is retried alone with QueryEntities so only the
// failing parents' fields error.
func (l *loader) flushList(ctx context.Context, g listGroup, b *listBatch) {
	l.mu.Lock()
	if l.listsOn[g] == b {
		delete(l.listsOn, g)
	}
	l.mu.Unlock()
	res, err := g.reader.QueryEntityGroups(ctx, g.entity, g.via, b.values, loom.Query{Namespace: g.ns})
	if err != nil {
		res = map[string][]loom.Row{}
		b.errs = map[string]error{}
		for _, v := range b.values {
			if len(b.values) == 1 || ctx.Err() != nil {
				b.errs[v] = err
				continue
			}
			rows, err := g.reader.QueryEntities(ctx, g.entity, listQuery(g.ns, g.via, v))
			if err != nil {
				b.errs[v] = err
			} else {
				res[v] = rows
			}
		}
	}
	b.res = res
	l.mu.Lock()
	for _, v := range b.values {
		if b.errs[v] == nil {
			l.lists[listKey{g.reader, g.entity, g.ns, g.via, v}] = res[v]
		}
	}
	l.mu.Unlock()
}

// The field pointer identifies a specific generated service + read; ids
// alone can coincide across aggregates, entities and services.
type rootKey struct {
	field *gql.Field
	ns    string
	id    uuid.UUID
}

func (l *loader) readRoot(ctx context.Context, k rootKey, load rootRead) (any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	l.mu.Lock()
	state, ok := l.roots[k]
	l.mu.Unlock()
	if ok {
		return state, nil
	}
	state, err := load(ctx, k.ns, k.id)
	if err == nil {
		l.mu.Lock()
		if l.roots == nil {
			l.roots = make(map[rootKey]any)
		}
		// Bound the number of extra retained states on broad queries.
		if len(l.roots) < 256 {
			l.roots[k] = state
		}
		l.mu.Unlock()
	}
	return state, err
}
