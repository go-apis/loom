package graphql

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
	gql "github.com/graphql-go/graphql"

	"github.com/go-apis/loom"
)

func (b *builder) addSub(name string, f *gql.Field) error {
	if _, dup := b.subs[name]; dup {
		return fmt.Errorf("graphql: subscription %q defined by two services — rename one side", name)
	}
	b.subs[name] = f
	return nil
}

// docChanged is the {x}Changed subscription: the current doc immediately
// (once it exists), then a fresh copy on every change — the same
// semantics as the services' SSE doc streams, driven by the same log
// wake-ups. graphql-go re-executes the selection per emitted payload.
// version names an aggregate's version field: an event that moves only the
// version is a change to a caller that selected it, and to no other.
func docChanged(cli *loom.Client, obj *gql.Object, g gate, version string, load func(ctx context.Context, ns string, id uuid.UUID) (map[string]any, error)) *gql.Field {
	return &gql.Field{
		Type: gql.NewNonNull(obj),
		Args: nsIDArgs(),
		Resolve: func(p gql.ResolveParams) (any, error) {
			return p.Source, nil // the payload docSubscribe emitted
		},
		Subscribe: func(p gql.ResolveParams) (any, error) {
			ns, id, err := parseNsID(p, g, load)
			if err != nil {
				return nil, err
			}
			asksVersion := version != "" && slices.Contains(selectedFields(p), version)
			ctx := p.Context
			out := make(chan any)
			go func() {
				defer close(out)
				wake, cancel := cli.Watch()
				defer cancel()
				// poll fallback, mirroring the services' stream loops
				poll := time.NewTicker(2 * time.Second)
				defer poll.Stop()
				var last []byte
				step := func() bool {
					doc, err := load(ctx, ns, id)
					if err != nil || doc == nil {
						return err == nil // absent row: keep waiting; error: end
					}
					if !asksVersion {
						delete(doc, versionKey)
					}
					raw, err := json.Marshal(doc)
					if err != nil || bytes.Equal(raw, last) {
						return err == nil
					}
					last = raw
					select {
					case out <- any(doc):
						return true
					case <-ctx.Done():
						return false
					}
				}
				if !step() {
					return
				}
				for {
					select {
					case <-ctx.Done():
						return
					case <-wake:
					case <-poll.C:
					}
					if !step() {
						return
					}
				}
			}()
			return out, nil
		},
	}
}

// listChanged is the {x}sChanged subscription: the filtered list as it
// stands, then the whole fresh list on every change — a live query.
// Requery-and-diff per log wake-up; no delta bookkeeping, so rows
// entering and leaving the filter just work. Sized for UI tables, not
// unbounded feeds — use where/limit.
func listChanged(cli *loom.Client, obj *gql.Object, g gate, query func(ctx context.Context, q loom.Query) ([]loom.Row, error), narrow func([]string) []string) *gql.Field {
	return &gql.Field{
		Type: gql.NewNonNull(gql.NewList(gql.NewNonNull(obj))),
		Args: listArgs(),
		Resolve: func(p gql.ResolveParams) (any, error) {
			return p.Source, nil
		},
		Subscribe: func(p gql.ResolveParams) (any, error) {
			q, err := queryFromArgs(p, g)
			if err != nil {
				return nil, err
			}
			q.Fields = withOrderField(narrow(listFields(p)), q.OrderBy)
			ctx := p.Context
			out := make(chan any)
			go func() {
				defer close(out)
				wake, cancel := cli.Watch()
				defer cancel()
				poll := time.NewTicker(2 * time.Second)
				defer poll.Stop()
				var last []byte
				step := func() bool {
					rows, err := query(ctx, q)
					if err != nil {
						return false
					}
					docs := rowDocs(rows, q.OrderBy)
					raw, err := json.Marshal(docs)
					if err != nil || bytes.Equal(raw, last) {
						return err == nil
					}
					last = raw
					select {
					case out <- any(docs):
						return true
					case <-ctx.Done():
						return false
					}
				}
				if !step() {
					return
				}
				for {
					select {
					case <-ctx.Done():
						return
					case <-wake:
					case <-poll.C:
					}
					if !step() {
						return
					}
				}
			}()
			return out, nil
		},
	}
}
