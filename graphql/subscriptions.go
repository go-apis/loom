package graphql

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"runtime/debug"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"
	gql "github.com/graphql-go/graphql"

	"github.com/go-apis/loom"
)

func (b *builder) addSub(name string, g gate, f *gql.Field) error {
	if _, dup := b.subs[name]; dup {
		return fmt.Errorf("graphql: subscription %q defined by two services — rename one side", name)
	}
	b.subs[name] = f
	if b.subGates == nil {
		b.subGates = map[string]rootGate{}
	}
	_, namespaced := f.Args["namespace"]
	b.subGates[name] = rootGate{gate: g, kind: "subscription", namespaced: namespaced}
	return nil
}

// Following is what a Final hook is asked about: a subscription and, for
// one that follows a single object, that object.
type Following struct {
	// Field is the subscription's name as the schema has it: "orderChanged",
	// "ordersAdded".
	Field     string
	Namespace string // AllNamespaces for a list over all of them
	Args      map[string]any
	// Doc is the object as last read, by its json field names, and nil while
	// it does not exist. Always nil for a list.
	Doc map[string]any
}

// Final says whether what a subscription follows is finished: nothing it
// would deliver is still to be written. It is asked before each read, so
// what was committed before it said so is read after, and delivered: every
// page that is left, then `complete`. It is asked again on each change to
// the log and every two seconds, so it should be cheap. An error ends the
// stream without `complete`.
type Final func(ctx context.Context, f Following) (bool, error)

func (b *builder) isFinal(p gql.ResolveParams, doc map[string]any) (bool, error) {
	if b.final == nil {
		return false, nil
	}
	ns, _ := p.Args["namespace"].(string)
	return b.final(p.Context, Following{Field: p.Info.FieldName, Namespace: ns, Args: p.Args, Doc: doc})
}

// streamEnd carries the error a subscription ended with to serveSSE:
// graphql-go only sees its channel close, as for one that finished.
type streamEnd struct {
	mu    sync.Mutex
	cause error
}

type streamEndKey struct{}

func (e *streamEnd) err() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.cause
}

// streamed runs a subscription. What run emits is delivered in order; its
// nil return completes the stream, and an error ends it with that error.
func streamed(ctx context.Context, run func(emit func(any) error) error) chan any {
	out := make(chan any)
	go func() {
		defer close(out)
		err := unpanicked(func() error {
			return run(func(payload any) error {
				if payload == nil {
					payload = nothing{}
				}
				select {
				case out <- payload:
					return nil
				case <-ctx.Done():
					return context.Cause(ctx)
				}
			})
		})
		if end, ok := ctx.Value(streamEndKey{}).(*streamEnd); ok && err != nil {
			end.mu.Lock()
			end.cause = err
			end.mu.Unlock()
		}
	}()
	return out
}

// unpanicked is run, with a panic as an error: on a subscription's own
// goroutine it would take the process down, not just the request.
func unpanicked(run func() error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			slog.Error("graphql: subscription panicked", "panic", r, "stack", string(debug.Stack()))
			err = errors.New("internal error")
		}
	}()
	return run()
}

// watched calls step now and after every change to the log, until it is
// done. The poll is the fallback of the services' own stream loops.
func watched(ctx context.Context, cli *loom.Client, step func() (done bool, err error)) error {
	wake, cancel := cli.Watch()
	defer cancel()
	poll := time.NewTicker(2 * time.Second)
	defer poll.Stop()
	for {
		if done, err := step(); done || err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-wake:
		case <-poll.C:
		}
	}
}

// changes is emit for payloads that repeat: one equal to the last is not
// sent again. The first always is, so a stream opens with what there is.
func changes(emit func(any) error) func(any) error {
	var last []byte
	return func(payload any) error {
		raw, err := json.Marshal(payload)
		if err != nil || bytes.Equal(raw, last) {
			return err
		}
		last = raw
		return emit(payload)
	}
}

// nothing is an emitted nil on its way through graphql-go, which executes a
// nil payload as an empty object.
type nothing struct{}

func payloadSource(p gql.ResolveParams) (any, error) {
	if p.Source == any(nothing{}) {
		return nil, nil
	}
	return p.Source, nil
}

// docChanged is the {x}Changed subscription: the doc as it is now, null
// while it does not exist, then a fresh copy on every change — driven by
// the same log wake-ups as the services' SSE doc streams. graphql-go
// re-executes the selection per emitted payload.
// The caller is held to the rules it was let in by on every read: when the
// row, or a row related to it, no longer passes them, the stream ends with
// the refusal a get would then have.
// Asked for by its key, it is the thing that had the key when the stream
// began that is followed.
// A joined field that is selected is part of the doc: it is resolved on every
// read, and a change to it alone is one to send (joined.go).
// version names an aggregate's version field: an event that moves only the
// version is a change to a caller that selected it, and to no other.
func (b *builder) docChanged(cli *loom.Client, obj *gql.Object, g gate, version string, from rowReader) *gql.Field {
	return &gql.Field{
		Type:    obj,
		Args:    g.identityArgs(),
		Resolve: payloadSource,
		Subscribe: func(p gql.ResolveParams) (any, error) {
			held, ns, id, err := parseNsID(p, g, from.target)
			if err != nil {
				return nil, err
			}
			if id == uuid.Nil && p.Args["key"] != nil { // there is no id to follow
				return nil, fmt.Errorf("no %s has this key", g.typ)
			}
			asksVersion := version != "" && slices.Contains(selectedFields(p), version)
			ctx := p.Context
			ruled, joins := g.rowFields(ctx, listFields(p)), b.joins(p, obj)
			load := func() (map[string]any, error) {
				state, err := from.read(ctx, ns, id)
				if err != nil {
					return nil, err
				}
				stored, err := from.stored(state, ns, id)
				if err == nil {
					err = held.still(ctx, stored)
				}
				if err != nil {
					return nil, err
				}
				return from.public(state, ns, id)
			}
			return streamed(ctx, func(emit func(any) error) error {
				send := changes(emit)
				return watched(ctx, cli, func() (bool, error) {
					doc, err := load()
					if err != nil {
						return false, err
					}
					done, err := b.isFinal(p, doc)
					if err != nil {
						return false, err
					}
					if done { // it may have changed since it was read
						if doc, err = load(); err != nil {
							return false, err
						}
					}
					if doc == nil {
						return done, send(nil)
					}
					if !asksVersion {
						delete(doc, versionKey)
					}
					docs := []map[string]any{doc}
					if err := ruled.mark(ctx, docs); err != nil {
						return false, err
					}
					if err := joins.read(ctx, docs); err != nil {
						return false, err
					}
					return done, send(doc)
				})
			}), nil
		},
	}
}

// listChanged is the {x}sChanged subscription: the filtered list as it
// stands, then the whole fresh list on every change — a live query.
// Requery-and-diff per log wake-up; no delta bookkeeping, so rows
// entering and leaving the filter just work. Sized for UI tables, not
// unbounded feeds — use where/limit, or {x}sAdded. A list longer than its
// limit is followed whole by {x}sPaged, and by its changes alone by {x}sDelta.
// The joined fields selected are read again with it.
func (b *builder) listChanged(cli *loom.Client, obj *gql.Object, g gate, query func(ctx context.Context, q loom.Query) ([]loom.Row, error), narrow func([]string) []string) *gql.Field {
	return &gql.Field{
		Type:    gql.NewNonNull(gql.NewList(gql.NewNonNull(obj))),
		Args:    listArgs(),
		Resolve: payloadSource,
		Subscribe: func(p gql.ResolveParams) (any, error) {
			q, err := pageQuery(p, g)
			if err != nil {
				return nil, err
			}
			ctx, asked := p.Context, listFields(p)
			ruled, joins := g.rowFields(ctx, asked), b.joins(p, obj)
			q.Fields = ruled.fetch(withOrderField(narrow(asked), q.OrderBy))
			return streamed(ctx, func(emit func(any) error) error {
				send := changes(emit)
				return watched(ctx, cli, func() (bool, error) {
					done, err := b.isFinal(p, nil)
					if err != nil {
						return false, err
					}
					rows, err := query(ctx, q)
					if err != nil {
						return false, err
					}
					docs := rowDocs(rows, q.OrderBy)
					if err := ruled.mark(ctx, docs); err != nil {
						return false, err
					}
					if err := joins.read(ctx, docs); err != nil {
						return false, err
					}
					return done, send(docs)
				})
			}), nil
		},
	}
}

// pages records a subscription whose `limit` is the size of a list in its
// payload, and what a document that opens it selects.
func (b *builder) pages(field string, selects ...string) {
	if b.pagedSubs == nil {
		b.pagedSubs = map[string][]string{}
	}
	b.pagedSubs[field] = selects
}

// livePageType is what {x}sPaged sends: one page of the list of obj.
func livePageType(name string, obj *gql.Object) *gql.Object {
	return gql.NewObject(gql.ObjectConfig{
		Name:        name + "LivePage",
		Description: "One page of a list of " + name + " that is followed whole, in place of what was received as this page before.",
		Fields: gql.Fields{
			"page": {Type: gql.NewNonNull(gql.Int), Resolve: mapField("page"), Description: "Which page this is, from 1."},
			"rows": {Type: gql.NewNonNull(gql.NewList(gql.NewNonNull(obj))), Resolve: mapField("rows"), Description: "The page's rows, in the list's order."},
			"more": {Type: gql.NewNonNull(gql.Boolean), Resolve: mapField("more"), Description: "Whether a page follows. When false the list ends here: drop every later page received before."},
		},
	})
}

// addPaged adds the {x}sPaged subscription beside a list's {x}sChanged.
func (b *builder) addPaged(cli *loom.Client, name string, obj *gql.Object, g gate, query loom.ListRead, narrow func([]string) []string) error {
	field := lowerFirst(name) + "sPaged"
	b.pages(field, "page", "more", "rows")
	return b.addSub(field, g, b.described(b.listPaged(cli, name, obj, g, query, narrow),
		"Every "+name+" matching a filter, a page of `limit` rows at a time to the end of the list, then each page again when it changes.", name))
}

// listPaged is the {x}sPaged subscription: the whole filtered list however
// long it is, a page of `limit` rows at a time, then on every change the
// pages that differ. A row that enters or leaves shifts those behind it, so
// their pages are sent too; the last page says that none follows.
// Every wake-up reads the list to its end, holding two pages at most and a
// digest of each page sent. A row that changes its place while the pages are
// read can be on none of them, or on two; the change that moved it wakes the
// stream again, and the pages then read put it right.
func (b *builder) listPaged(cli *loom.Client, name string, obj *gql.Object, g gate, query loom.ListRead, narrow func([]string) []string) *gql.Field {
	args := listArgs()
	delete(args, "after")
	return &gql.Field{
		Type:    gql.NewNonNull(livePageType(name, obj)),
		Args:    args,
		Resolve: payloadSource,
		Subscribe: func(p gql.ResolveParams) (any, error) {
			// from here on the selection is the rows', as in every list
			list := p
			list.Info.FieldASTs = childFields(p, "rows")
			q, err := queryFromArgs(list, g)
			if err != nil {
				return nil, err
			}
			if q.Limit <= 0 {
				q.Limit = 100 // what every list reads
			}
			q.Limit = min(q.Limit, loom.MaxPage)
			ctx, asked := p.Context, listFields(list)
			ruled, joins := g.rowFields(ctx, asked), b.joins(list, obj)
			q.Fields = ruled.fetch(withOrderField(narrow(asked), q.OrderBy))
			return streamed(ctx, func(emit func(any) error) error {
				var sent [][sha256.Size]byte // by page
				send := func(n int, page map[string]any) error {
					raw, err := json.Marshal(page)
					if err != nil {
						return err
					}
					sum := sha256.Sum256(raw)
					if n < len(sent) && sent[n] == sum {
						return nil
					}
					if n == len(sent) {
						sent = append(sent, sum)
					}
					sent[n] = sum
					return emit(page)
				}
				return watched(ctx, cli, func() (bool, error) {
					done, err := b.isFinal(p, nil)
					if err != nil {
						return false, err
					}
					rows, err := query(ctx, q)
					if err != nil {
						return false, err
					}
					for n := 0; ; n++ {
						next, err := pageAfter(ctx, query, q, rows)
						if err != nil {
							return false, err
						}
						docs := rowDocs(rows, q.OrderBy)
						if err := ruled.mark(ctx, docs); err != nil {
							return false, err
						}
						if err := joins.read(ctx, docs); err != nil {
							return false, err
						}
						if err := send(n, map[string]any{"page": n + 1, "rows": docs, "more": len(next) > 0}); err != nil {
							return false, err
						}
						if len(next) == 0 {
							sent = sent[:n+1] // the caller has dropped the rest
							return done, nil
						}
						rows = next
					}
				})
			}), nil
		},
	}
}

// pageAfter reads the page past rows, which q read: none past a short one.
func pageAfter(ctx context.Context, query loom.ListRead, q loom.Query, rows []loom.Row) ([]loom.Row, error) {
	if len(rows) < q.Limit {
		return nil, nil
	}
	last := rows[len(rows)-1]
	after, err := last.Cursor(q.OrderBy)
	if err != nil {
		if len(q.Fields) > 0 {
			return nil, err
		}
		// a whole document without the order field sorts as a null
		after = loom.Cursor{ID: last.ID, Namespace: last.Namespace, Null: true}
	}
	q.After = &after
	return query(ctx, q)
}

// liveDeltaType is what {x}sDelta sends: how rows of obj came to differ.
func liveDeltaType(name string, obj *gql.Object) *gql.Object {
	change := gql.NewObject(gql.ObjectConfig{
		Name:        name + "LiveChange",
		Description: "How one " + name + " of a followed list differs from what was received before.",
		Fields: gql.Fields{
			"change":    {Type: gql.NewNonNull(liveChangeKind), Resolve: mapField("change")},
			"namespace": {Type: gql.NewNonNull(scalarNamespace), Resolve: mapField("namespace")},
			"id":        {Type: gql.NewNonNull(scalarUUID), Resolve: mapField("id")},
			"row":       {Type: obj, Resolve: mapField("row"), Description: "The " + name + " as this change left it, null when it was removed."},
		},
	})
	return gql.NewObject(gql.ObjectConfig{
		Name:        name + "LiveDelta",
		Description: "What changed in a list of " + name + " since the payload before.",
		Fields: gql.Fields{
			"changes": {Type: gql.NewNonNull(gql.NewList(gql.NewNonNull(change))), Resolve: mapField("changes")},
			"more":    {Type: gql.NewNonNull(gql.Boolean), Resolve: mapField("more"), Description: "Whether the next payload goes on with the same answer, which was longer than `limit`."},
		},
	})
}

// addDelta adds the {x}sDelta subscription beside a list's {x}sChanged.
func (b *builder) addDelta(cli *loom.Client, name string, obj *gql.Object, g gate, narrow func([]string) []string) error {
	field := lowerFirst(name) + "sDelta"
	b.pages(field, "more", "changes.change", "changes.namespace", "changes.id", "changes.row")
	return b.addSub(field, g, b.described(b.listDelta(cli, name, obj, g, narrow),
		"Every "+name+" matching a filter, then only the rows added, changed or removed, each change once.", name))
}

// listDelta is the {x}sDelta subscription: the whole filtered list however
// long it is, every row as ADDED, then each change that was committed to it
// and no other row. A row has changed when what the caller selected of it has.
// A loom.Follower gives every commit in turn, so two that fall between two
// reads are both sent, and so is what a commit to a related row made of the
// list: it is then read whole, as that commit left it, holding a page of it, a
// payload and a digest of each row sent. The order is the commits': there is
// no `order` to ask for.
// A joined field has no such journal, as a hand-written join can read
// anything. With one selected, each look first goes through the list again, as
// the last look left it, for the rows whose joined fields read differently now.
func (b *builder) listDelta(cli *loom.Client, name string, obj *gql.Object, g gate, narrow func([]string) []string) *gql.Field {
	args := listArgs()
	delete(args, "after")
	delete(args, "order")
	args["limit"] = &gql.ArgumentConfig{Type: gql.Int, Description: "The most changes in one payload."}
	return &gql.Field{
		Type:    gql.NewNonNull(liveDeltaType(name, obj)),
		Args:    args,
		Resolve: payloadSource,
		Subscribe: func(p gql.ResolveParams) (any, error) {
			// from here on the selection is the rows', as in every list
			list := p
			list.Info.FieldASTs = childFields(list, "changes")
			list.Info.FieldASTs = childFields(list, "row")
			q, err := queryFromArgs(list, g)
			if err != nil {
				return nil, err
			}
			limit := q.Limit
			if limit <= 0 {
				limit = 100 // what every list reads
			}
			limit = min(limit, loom.MaxPage)
			ctx, asked := p.Context, listFields(list)
			ruled, joins := g.rowFields(ctx, asked), b.joins(list, obj)
			fields := narrow(asked)
			if fields != nil && len(fields) == 0 {
				fields = []string{"id"} // nothing of the state, where none is all of it
			}
			q.Fields = ruled.fetch(fields)
			unseen := b.unseen(ctx, name, g, asked, selectedFields(list))
			ruledFields := slices.Sorted(maps.Keys(ruled.rows))
			tests := make([]loom.Where, len(ruledFields))
			for i, f := range ruledFields {
				tests[i] = ruled.rows[f]
			}
			return streamed(ctx, func(emit func(any) error) error {
				type key struct{ ns, id string }
				sent := map[key][sha256.Size]byte{}
				listed := map[key]bool{} // by the pages of the list read so far
				opened := false
				rows, err := cli.Follow(ctx, name, q, tests...)
				if err != nil {
					return err
				}
				defer func() {
					ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
					defer cancel()
					if err := rows.Close(ctx); err != nil { // its lease ends by itself
						slog.Warn("graphql: stop following a list", "list", name, "err", err)
					}
				}()
				return watched(ctx, cli, func() (bool, error) {
					done, err := b.isFinal(p, nil)
					if err != nil {
						return false, err
					}
					changes := []map[string]any{}
					add := func(kind string, k key, row any) error {
						if len(changes) == limit {
							if err := emit(map[string]any{"changes": changes, "more": true}); err != nil {
								return err
							}
							changes = nil
						}
						changes = append(changes, map[string]any{"change": kind, "namespace": k.ns, "id": k.id, "row": row})
						return nil
					}
					there := func(k key, doc map[string]any) error {
						sum, err := seenDigest(doc, unseen)
						if err != nil {
							return err
						}
						last, ok := sent[k]
						if ok && last == sum {
							return nil
						}
						sent[k] = sum
						if ok {
							return add("CHANGED", k, doc)
						}
						return add("ADDED", k, doc)
					}
					gone := func(k key) error {
						if _, ok := sent[k]; !ok {
							return nil
						}
						delete(sent, k)
						return add("REMOVED", k, nil)
					}
					if joins != nil {
						rows.Again()
					}
					err = rows.Read(ctx, func(step loom.FollowStep) error {
						var docs []map[string]any // of the changes with a row
						for _, c := range step.Changes {
							if c.Row == nil {
								continue
							}
							doc := rowDocs([]loom.Row{*c.Row}, "updated_at")[0]
							if len(ruledFields) > 0 {
								marks := make(map[string]bool, len(ruledFields))
								for i, f := range ruledFields {
									marks[f] = c.Matches[i]
								}
								ruled.shown(doc, marks)
							}
							docs = append(docs, doc)
						}
						if err := joins.read(ctx, docs); err != nil {
							return err
						}
						for _, c := range step.Changes {
							k := key{c.Namespace, c.ID}
							if c.Row == nil {
								if err := gone(k); err != nil {
									return err
								}
								continue
							}
							doc := docs[0]
							docs = docs[1:]
							if step.List {
								listed[k] = true
							}
							if err := there(k, doc); err != nil {
								return err
							}
						}
						if !step.Last {
							return nil
						}
						for k := range sent {
							if !listed[k] {
								if err := gone(k); err != nil {
									return err
								}
							}
						}
						clear(listed)
						return nil
					})
					if err != nil {
						return false, err
					}
					if opened && len(changes) == 0 {
						return done, nil
					}
					opened = true // with an empty payload when there is nothing yet
					return done, emit(map[string]any{"changes": changes, "more": false})
				})
			}), nil
		},
	}
}

// unseen is what a list's documents hold that the caller will not see on any
// row: the identity fields every row carries and it did not select, and the
// fields asked for that no row shows it.
func (b *builder) unseen(ctx context.Context, name string, g gate, asked, selected []string) []string {
	var out []string
	for field, key := range map[string]string{"updatedAt": "updatedAt", "cursor": "cursor", b.types[name].version: versionKey} {
		if !slices.Contains(selected, field) {
			out = append(out, key)
		}
	}
	for _, f := range asked {
		if rows, every := fieldRows(ctx, g.fields[f]); !every && !rows.Possible("") {
			out = append(out, f)
		}
	}
	return out
}

// seenDigest is a digest of what a caller sees of a marked document.
func seenDigest(doc map[string]any, unseen []string) ([sha256.Size]byte, error) {
	seen := maps.Clone(doc)
	for _, f := range unseen {
		delete(seen, f)
	}
	marks, _ := doc[shownKey].(map[string]bool)
	for f, shown := range marks {
		if !shown {
			delete(seen, f)
		}
	}
	raw, err := json.Marshal(seen)
	return sha256.Sum256(raw), err
}

// listAdded is the {x}sAdded subscription of a @table aggregate: each row
// once, a page at a time, in the order the aggregates were created. A row's
// cursor is its place in the log (loom.Client.QueryAdded), so a stream
// opened again with the last one received goes on where that one stopped.
// A joined field is resolved when its row is sent, and does not repeat it.
func (b *builder) listAdded(cli *loom.Client, name string, obj *gql.Object, g gate, narrow func([]string) []string) *gql.Field {
	args := listArgs()
	delete(args, "order")
	args["limit"] = &gql.ArgumentConfig{Type: gql.Int, Description: "The most rows in one page."}
	args["after"] = &gql.ArgumentConfig{Type: gql.String, Description: "Resume past a row: the `cursor` of the last row received from this subscription."}
	return &gql.Field{
		Type:        gql.NewNonNull(gql.NewList(gql.NewNonNull(obj))),
		Description: "Every " + name + " matching a filter, oldest first and each one once, in pages: those there are, then those added. The first page can be empty. The filter is tested once, when a row is reached.",
		Args:        args,
		Resolve:     payloadSource,
		Subscribe: func(p gql.ResolveParams) (any, error) {
			q, err := queryFromArgs(p, g)
			if err != nil {
				return nil, err
			}
			var after int64
			if s, ok := p.Args["after"].(string); ok && s != "" {
				if after, err = decodeAddedCursor(name, s); err != nil {
					return nil, err
				}
			}
			ctx, asked := p.Context, listFields(p)
			ruled := g.rowFields(ctx, asked)
			q.Fields = ruled.fetch(narrow(asked))
			return streamed(ctx, func(emit func(any) error) error {
				opened := false
				return watched(ctx, cli, func() (bool, error) {
					done, err := b.isFinal(p, nil)
					if err != nil {
						return false, err
					}
					for {
						page, err := cli.QueryAdded(ctx, name, q, after)
						if err != nil {
							return false, err
						}
						// say at once that there is nothing yet
						if len(page.Rows) > 0 || (!opened && !page.More) {
							docs := addedDocs(name, page.Rows)
							if err := ruled.mark(ctx, docs); err != nil {
								return false, err
							}
							if err := emit(docs); err != nil {
								return false, err
							}
							opened = true
						}
						after = page.Next
						if !page.More {
							return done, nil
						}
					}
				})
			}), nil
		},
	}
}

func addedDocs(name string, added []loom.AddedRow) []map[string]any {
	rows := make([]loom.Row, len(added))
	for i, r := range added {
		rows[i] = r.Row
	}
	docs := rowDocs(rows, "")
	for i, r := range added {
		docs[i]["cursor"] = encodeAddedCursor(name, r.Seq)
	}
	return docs
}

// An added cursor names its list, and has two parts to a page cursor's
// three: neither is taken for the other.
func encodeAddedCursor(name string, seq int64) string {
	raw, _ := json.Marshal([]string{name, strconv.FormatInt(seq, 10)})
	return base64.RawURLEncoding.EncodeToString(raw)
}

func decodeAddedCursor(name, s string) (int64, error) {
	var parts []string
	raw, err := base64.RawURLEncoding.DecodeString(s)
	if err == nil {
		err = json.Unmarshal(raw, &parts)
	}
	if err == nil && len(parts) == 2 && parts[0] == name {
		if seq, err := strconv.ParseInt(parts[1], 10, 64); err == nil && seq > 0 {
			return seq, nil
		}
	}
	return 0, errors.New("after: not a cursor of this subscription — pass a row's `cursor` as it was received")
}
