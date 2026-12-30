package loom

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/go-apis/loom/internal/e2e"
)

type handlerNote struct {
	Text string `json:"text"`
}

// handlerNoteCmd writes a Note, a record.
type handlerNoteCmd struct {
	CommandBase
	text string
}

func (*handlerNoteCmd) LoomCommand() string { return "WriteNote" }

// handlerListCmd runs list in the command's own handler.
type handlerListCmd struct {
	CommandBase
	list func(context.Context) error
}

func (*handlerListCmd) LoomCommand() string { return "ListAll" }

// A handler or policy lists records and entities on its dispatch's own
// transaction: with the pool's only connection held by that transaction the
// lists still finish, and they show what the unit has written so far.
func TestProductGapG40(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		reg := sqtRegistry(sqtColumns)
		reg.Projections = append(reg.Projections, &ProjectionDef{Name: "Summaries", Entity: "Summary", NewState: func() EntityState { return &sqtState{} }})
		reg.Records = []*RecordDef{{
			Name: "Note", NewState: func() any { return &handlerNote{} },
			Commands: []*RecordCommandDef{{
				Name: "WriteNote", New: func() Command { return &handlerNoteCmd{} },
				Handle: func(_ context.Context, state any, cmd Command) ([]any, error) {
					state.(*handlerNote).Text = cmd.(*handlerNoteCmd).text
					return nil, nil
				},
			}},
		}}
		reg.Aggregates = append(reg.Aggregates, &AggregateDef{
			Name: "Lister", NewState: func() AggregateState { return watchedState{} },
			Commands: []*CommandDef{{
				Name: "ListAll", New: func() Command { return &handlerListCmd{} },
				Handle: func(ctx context.Context, _ AggregateState, cmd Command) ([]any, error) {
					return nil, cmd.(*handlerListCmd).list(ctx)
				},
			}},
		})
		var react func(context.Context) error
		reg.Policies = []*ReactorDef{{
			Name: "listOnSet", Events: []string{"Set"},
			React: func(ctx context.Context, _ *Event) ([]Command, error) {
				if react == nil {
					return nil, nil
				}
				return nil, react(ctx)
			},
		}}

		cfg := Config{DB: store.DB, SQLitePath: store.SQLitePath, Registry: reg, Generation: -1}
		if store.Postgres() { // SQLite has a single connection as it is
			pcfg := store.DB.Config()
			pcfg.MaxConns, pcfg.MinConns = 1, 0
			one, err := pgxpool.NewWithConfig(t.Context(), pcfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(one.Close)
			cfg.DB = one
		}
		c := openResourceTest(t, cfg)
		if err := c.Migrate(t.Context()); err != nil {
			t.Fatal(err)
		}

		thing := func(ns, name string) Command {
			return &sqtSetThing{NS: ns, ID: uuid.New(), State: sqtState{Name: name, At: time.Now()}}
		}
		note := func(ns, text string) Command {
			return &handlerNoteCmd{CommandBase: CommandBase{Namespace: ns, AggregateID: uuid.New()}, text: text}
		}
		list := func(f func(context.Context) error) Command {
			return &handlerListCmd{CommandBase: CommandBase{Namespace: "a", AggregateID: uuid.New()}, list: f}
		}
		type query func(context.Context, string, Query) ([]Row, error)
		// expect pages through a list one row at a time, ordered by field.
		expect := func(ctx context.Context, read query, name, field string, want ...string) error {
			q := Query{Namespace: "a", OrderBy: field, Limit: 1, Filters: []Filter{{Field: field, Op: "ne", Value: "hidden"}}}
			var got []string
			for {
				rows, err := read(ctx, name, q)
				if err != nil {
					return fmt.Errorf("list %s: %w", name, err)
				}
				if len(rows) == 0 {
					break
				}
				cur, err := rows[0].Cursor(field)
				if err != nil {
					return err
				}
				got, q.After = append(got, cur.Value), &cur
			}
			if !slices.Equal(got, want) {
				return fmt.Errorf("%s = %q, want %q", name, got, want)
			}
			return nil
		}
		both := func(ctx context.Context, records, entities query, want ...string) error {
			return errors.Join(expect(ctx, records, "Note", "text", want...), expect(ctx, entities, "Thing", "name", want...))
		}
		// bounded: a list that waits for the held connection never returns
		bounded := func(t *testing.T) context.Context {
			t.Helper()
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			t.Cleanup(cancel)
			return ctx
		}

		if err := c.Dispatch(t.Context(), thing("a", "first"), note("a", "first"), thing("b", "other"), note("b", "other")); err != nil {
			t.Fatal(err)
		}

		t.Run("command", func(t *testing.T) {
			ctx, refused, lists := bounded(t), errors.New("refused"), 0
			see := func(want ...string) Command {
				return list(func(ctx context.Context) error {
					lists++
					return both(ctx, QueryRecords, QueryEntities, want...)
				})
			}
			unit := []Command{see("first"), thing("a", "second"), note("a", "second"), thing("a", "hidden"), note("a", "hidden"), see("first", "second")}
			// what a rejected unit listed is gone with it
			if err := c.Dispatch(ctx, append(slices.Clone(unit), list(func(context.Context) error { return refused }))...); !errors.Is(err, refused) {
				t.Fatalf("Dispatch = %v", err)
			}
			if err := both(ctx, c.QueryRecords, c.QueryEntities, "first"); err != nil {
				t.Fatal(err)
			}
			if err := c.Dispatch(ctx, unit...); err != nil {
				t.Fatal(err)
			}
			if err := both(ctx, c.QueryRecords, c.QueryEntities, "first", "second"); err != nil {
				t.Fatal(err)
			}
			if lists != 4 {
				t.Fatalf("listed %d times, want 4", lists)
			}
		})

		t.Run("policy", func(t *testing.T) {
			ctx, reacted := bounded(t), false
			react = func(ctx context.Context) error {
				reacted = true
				return both(ctx, QueryRecords, QueryEntities, "first", "second", "third")
			}
			defer func() { react = nil }()
			if err := c.Dispatch(ctx, note("a", "third"), thing("a", "third")); err != nil {
				t.Fatal(err)
			}
			if !reacted {
				t.Fatal("the policy did not run")
			}
		})

		// a projection's entity kept as a document, written by the unit
		t.Run("document entity", func(t *testing.T) {
			write := func(ctx context.Context, tx Tx) error {
				_, err := tx.Exec(ctx, `INSERT INTO loom_entities(service,namespace,entity_type,id,data) VALUES($1,'a','Summary',$2,$3)`,
					c.reg.Service, uuid.New(), []byte(`{"name":"one"}`))
				return err
			}
			if err := c.dispatch(bounded(t), write, nil, list(func(ctx context.Context) error {
				return expect(ctx, QueryEntities, "Summary", "name", "one")
			})); err != nil {
				t.Fatal(err)
			}
		})

		t.Run("refused lists", func(t *testing.T) {
			if err := c.Dispatch(bounded(t), list(func(ctx context.Context) error {
				for name, read := range map[string]query{"record": QueryRecords, "entity": QueryEntities} {
					if _, err := read(ctx, "Nope", Query{Namespace: "a"}); err == nil || !strings.Contains(err.Error(), "unknown "+name+" Nope") {
						return fmt.Errorf("unknown %s: %v", name, err)
					}
				}
				return nil
			})); err != nil {
				t.Fatal(err)
			}
			for _, read := range []query{QueryRecords, QueryEntities} {
				if _, err := read(t.Context(), "Note", Query{Namespace: "a"}); err == nil || !strings.Contains(err.Error(), "no runtime in context") {
					t.Errorf("outside a handler: %v", err)
				}
				ctx := WithStateReader(t.Context(), struct{ StateReader }{c})
				if _, err := read(ctx, "Note", Query{Namespace: "a"}); err == nil || !strings.Contains(err.Error(), "QueryReader") {
					t.Errorf("a reader that cannot list: %v", err)
				}
			}
		})

		// a process reacts outside any transaction, and lists on the pool
		t.Run("process", func(t *testing.T) {
			ctx := withReader(bounded(t), c)
			for name, reads := range map[string][2]query{"Note": {QueryRecords, c.QueryRecords}, "Thing": {QueryEntities, c.QueryEntities}} {
				got, err := reads[0](ctx, name, Query{Namespace: "a"})
				want, werr := reads[1](ctx, name, Query{Namespace: "a"})
				if err != nil || werr != nil || len(got) == 0 || !reflect.DeepEqual(got, want) {
					t.Errorf("%s = %+v, %v; the client lists %+v, %v", name, got, err, want, werr)
				}
			}
		})
	})
}
