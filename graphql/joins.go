package graphql

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	gql "github.com/graphql-go/graphql"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/jsondoc"
)

// declaredJoin turns a schema-declared JoinDef into a Join with the
// generic resolver: single joins follow the local Via field to the
// target's row id (dangling or null FK → null edge); list joins collect
// the target rows whose Via field equals this row's id. Both stay inside
// the source row's namespace — the parent query's Access already vetted
// it.
func declaredJoin(jd *loom.JoinDef, target entityReader) Join {
	j := Join{OnType: jd.OnEntity, Field: jd.Field, Returns: jd.Entity, List: jd.List}
	entity, via := jd.Entity, jd.Via
	if jd.List {
		docs := func(rows []loom.Row, err error) (any, error) {
			if err != nil {
				return nil, err
			}
			out := make([]map[string]any, 0, len(rows))
			for _, r := range rows {
				doc, err := jsondoc.DecodeExact(r.Data)
				if err != nil {
					return nil, err
				}
				doc["id"], doc["namespace"] = r.ID, r.Namespace
				if r.Version > 0 {
					doc[versionKey] = r.Version
				}
				out = append(out, doc)
			}
			return out, nil
		}
		j.Resolve = func(ctx context.Context, src map[string]any) (any, error) {
			ns, val := fmt.Sprint(src["namespace"]), fmt.Sprint(src["id"])
			l := loaderFrom(ctx)
			if l == nil { // a subscription's payload: always a fresh direct read
				return docs(target.QueryEntities(ctx, entity, listQuery(ns, via, val)))
			}
			// enqueue now, read later, as for single joins: a page of
			// parents shares one QueryEntityGroups read per namespace
			load := l.enqueueList(ctx, target, entity, ns, via, val)
			return func() (any, error) { return docs(load()) }, nil
		}
		return j
	}
	j.Resolve = func(ctx context.Context, src map[string]any) (any, error) {
		id, err := uuid.Parse(fmt.Sprint(src[via]))
		if err != nil {
			return nil, nil // null or malformed FK → null edge
		}
		ns := fmt.Sprint(src["namespace"])
		doc := func(state loom.EntityState, err error) (any, error) {
			if state == nil || err != nil {
				return nil, err
			}
			return toDoc(state, ns, id.String())
		}
		l := loaderFrom(ctx)
		if l == nil { // a subscription's payload: always a fresh direct read
			return doc(target.Entity(ctx, entity, ns, id))
		}
		// enqueue now, read later: graphql-go forces thunks only after
		// resolving every sibling, so a page of parents shares one
		// Entities read per (client, entity, namespace)
		load := l.enqueue(ctx, target, entity, ns, id)
		return func() (any, error) { return doc(load()) }, nil
	}
	return j
}

func (b *builder) join(j Join) error {
	on, ok := b.types[j.OnType]
	if !ok {
		return fmt.Errorf("graphql: join on unknown type %s", j.OnType)
	}
	var out gql.Output
	if ret, ok := b.types[j.Returns]; ok {
		out = ret.obj
	} else if s, ok := scalarByName(j.Returns); ok {
		out = s
	} else {
		return fmt.Errorf("graphql: join %s.%s returns unknown type %s", j.OnType, j.Field, j.Returns)
	}
	if j.List {
		out = gql.NewList(gql.NewNonNull(out))
	}
	resolve := j.Resolve
	on.obj.AddFieldConfig(j.Field, &gql.Field{
		Type:        out,
		Description: j.Doc,
		Resolve: func(p gql.ResolveParams) (any, error) {
			src, _ := p.Source.(map[string]any)
			if src == nil {
				return nil, nil
			}
			if kept, ok := src[joinedKey].(*joinedFields); ok {
				if got, ok := kept.values[j.Field]; ok {
					return got.v, got.err
				}
			}
			return resolve(p.Context, src)
		},
	})
	return nil
}
