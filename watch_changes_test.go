package loom

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/google/uuid"
)

type watchedCmd struct {
	CommandBase
	aggregate string
	events    []any
	err       error
}

func (c *watchedCmd) LoomCommand() string { return "Touch" + c.aggregate }

type watchedState struct{}

func (watchedState) Fold(string, any) error { return nil }

type watchedMade struct{}

func (*watchedMade) LoomEvent() string { return "Made" }

type watchedMoved struct{}

func (*watchedMoved) LoomEvent() string { return "Moved" }

func watchedRegistry(service string) *Registry {
	reg := &Registry{Service: service, Events: []*EventDef{
		{Name: "Made", New: func() any { return new(watchedMade) }},
		{Name: "Moved", New: func() any { return new(watchedMoved) }},
	}}
	for _, name := range []string{"Box", "Crate"} {
		reg.Aggregates = append(reg.Aggregates, &AggregateDef{
			Name:     name,
			NewState: func() AggregateState { return watchedState{} },
			Commands: []*CommandDef{{
				Name: "Touch" + name, New: func() Command { return &watchedCmd{aggregate: name} }, Emits: []string{"Made", "Moved"},
				Handle: func(_ context.Context, _ AggregateState, cmd Command) ([]any, error) {
					return cmd.(*watchedCmd).events, cmd.(*watchedCmd).err
				},
			}},
		})
	}
	return reg
}

// A filtered watcher is told of the committed events that match, whichever
// instance wrote them, and of nothing else.
func TestProductGapG20(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		// A client of its own: on PostgreSQL it shares only the database with
		// the others, on SQLite only the file.
		open := func(t *testing.T, service string) *Client {
			t.Helper()
			c := openResourceTest(t, Config{DB: store.DB, SQLitePath: store.SQLitePath, Registry: watchedRegistry(service), Generation: -1})
			if err := c.Migrate(t.Context()); err != nil {
				t.Fatal(err)
			}
			return c
		}
		watch := func(t *testing.T, c *Client, filter ChangeFilter) <-chan Change {
			t.Helper()
			changes, err := c.WatchChanges(t.Context(), filter)
			if err != nil {
				t.Fatal(err)
			}
			return changes
		}
		next := func(t *testing.T, changes <-chan Change) Change {
			t.Helper()
			select {
			case change, ok := <-changes:
				if !ok {
					t.Fatal("the channel closed")
				}
				return change
			case <-time.After(20 * time.Second):
				t.Fatal("the watcher was not woken")
			}
			return Change{}
		}
		// quiet outlasts the watcher's poll, so it has read the log again.
		quiet := func(t *testing.T, changes <-chan Change) {
			t.Helper()
			select {
			case change, ok := <-changes:
				t.Fatalf("the watcher was woken: %+v, open %t", change, ok)
			case <-time.After(changePoll + changePoll/2):
			}
		}
		touch := func(aggregate, ns string, id uuid.UUID, events ...any) *watchedCmd {
			return &watchedCmd{CommandBase: CommandBase{Namespace: ns, AggregateID: id}, aggregate: aggregate, events: events}
		}
		dispatch := func(t *testing.T, c *Client, cmds ...Command) {
			t.Helper()
			if err := c.Dispatch(t.Context(), cmds...); err != nil {
				t.Fatal(err)
			}
		}
		made, moved := &watchedMade{}, &watchedMoved{}

		t.Run("no-op, unrelated, failed and matching", func(t *testing.T) {
			c := open(t, "watch_one")
			id := uuid.New()
			dispatch(t, c, touch("Box", "a", id, made)) // before the watch
			changes := watch(t, c, ChangeFilter{Types: []string{"Made"}})
			dispatch(t, c, touch("Box", "a", id))
			quiet(t, changes)
			dispatch(t, c, touch("Box", "a", id, moved))
			quiet(t, changes)
			refused := touch("Box", "a", id)
			refused.err = errors.New("refused")
			if err := c.Dispatch(t.Context(), touch("Box", "a", id, made), refused); !errors.Is(err, refused.err) {
				t.Fatalf("Dispatch = %v", err)
			}
			quiet(t, changes)

			before := time.Now()
			ctx := WithMeta(t.Context(), Metadata{CorrelationID: "corr", CausationID: "cause", Actor: "me"})
			if err := c.Dispatch(ctx, touch("Box", "a", id, moved, made)); err != nil {
				t.Fatal(err)
			}
			got := next(t, changes)
			rows, err := c.QueryLog(t.Context(), LogQuery{Limit: 1})
			if err != nil || len(rows) != 1 {
				t.Fatalf("log = %+v, %v", rows, err)
			}
			want := Change{GlobalSeq: rows[0].GlobalSeq, Namespace: "a", AggregateType: "Box", AggregateID: id,
				Version: 4, Type: "Made", At: got.At, Meta: Metadata{CorrelationID: "corr", CausationID: "cause", Actor: "me"}}
			if got != want || !got.At.Equal(rows[0].At) || got.At.Before(before.Add(-time.Minute)) {
				t.Errorf("change = %+v, want %+v at %s", got, want, rows[0].At)
			}
			quiet(t, changes)
		})

		t.Run("each filter", func(t *testing.T) {
			c, other := open(t, "watch_filters"), open(t, "watch_other")
			x, y := uuid.New(), uuid.New()
			all := []Command{
				touch("Box", "a", x, made, moved),
				touch("Box", "b", x, made),
				touch("Crate", "a", x, made),
				touch("Box", "a", y, made),
			}
			for _, tc := range []struct {
				name   string
				filter ChangeFilter
				want   []int // positions in the log of what all appends
			}{
				{"none", ChangeFilter{}, []int{0, 1, 2, 3, 4}},
				{"type", ChangeFilter{Types: []string{"Moved"}}, []int{1}},
				{"types", ChangeFilter{Types: []string{"Moved", "Made"}}, []int{0, 1, 2, 3, 4}},
				{"aggregate type", ChangeFilter{AggregateTypes: []string{"Crate"}}, []int{3}},
				{"aggregate ID", ChangeFilter{AggregateIDs: []uuid.UUID{y}}, []int{4}},
				{"namespace", ChangeFilter{Namespaces: []string{"b"}}, []int{2}},
				{"all of them", ChangeFilter{Types: []string{"Made"}, AggregateTypes: []string{"Box"}, AggregateIDs: []uuid.UUID{x}, Namespaces: []string{"a", "c"}}, []int{0}},
			} {
				t.Run(tc.name, func(t *testing.T) {
					changes := watch(t, c, tc.filter)
					dispatch(t, other, all...)
					dispatch(t, c, all...)
					rows, err := c.QueryLog(t.Context(), LogQuery{Limit: 5})
					if err != nil || len(rows) != 5 {
						t.Fatalf("log = %+v, %v", rows, err)
					}
					for _, i := range tc.want {
						if got := next(t, changes); got.GlobalSeq != rows[4-i].GlobalSeq || got.Type != rows[4-i].Type {
							t.Errorf("got %+v, want event %+v", got, rows[4-i])
						}
					}
					quiet(t, changes)
				})
			}
		})

		t.Run("only after commit", func(t *testing.T) {
			c := open(t, "watch_commit")
			changes := watch(t, c, ChangeFilter{Types: []string{"Made"}})
			appended, commit := make(chan struct{}), make(chan struct{})
			done := make(chan error, 1)
			go func() {
				done <- c.dispatch(t.Context(), nil, func(context.Context, Tx) error {
					close(appended)
					<-commit
					return nil
				}, touch("Box", "a", uuid.New(), made))
			}()
			select {
			case <-appended:
			case err := <-done:
				t.Fatalf("dispatch ended before its commit: %v", err)
			}
			c.broadcastLog() // a wake for something else
			select {
			case change := <-changes:
				t.Errorf("woken before the commit: %+v", change)
			case <-time.After(changePoll + changePoll/2):
			}
			close(commit)
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			next(t, changes)
		})

		t.Run("another instance", func(t *testing.T) {
			for _, started := range []bool{true, false} {
				t.Run(fmt.Sprintf("started=%t", started), func(t *testing.T) {
					service := fmt.Sprintf("watch_remote_%t", started)
					c, writer := open(t, service), open(t, service)
					if started {
						ctx, cancel := context.WithCancel(t.Context())
						defer func() {
							cancel()
							if err := c.Close(context.Background()); err != nil {
								t.Error(err)
							}
						}()
						if err := c.Start(ctx, time.Hour); err != nil {
							t.Fatal(err)
						}
					}
					changes := watch(t, c, ChangeFilter{Types: []string{"Made"}, Namespaces: []string{"a"}})
					id := uuid.New()
					dispatch(t, writer, touch("Box", "a", id))
					dispatch(t, writer, touch("Box", "a", id, moved))
					dispatch(t, writer, touch("Box", "b", id, made))
					quiet(t, changes)
					dispatch(t, writer, touch("Box", "a", id, made))
					if got := next(t, changes); got.AggregateID != id || got.Namespace != "a" || got.Version != 2 {
						t.Errorf("change = %+v", got)
					}
				})
			}
		})

		t.Run("a slow receiver loses nothing", func(t *testing.T) {
			c := open(t, "watch_slow")
			changes := watch(t, c, ChangeFilter{Types: []string{"Made"}})
			const n = changePage + 20 // more than one page
			events := make([]any, 2*n)
			for i := range events {
				events[i] = moved
				if i%2 == 1 {
					events[i] = made
				}
			}
			dispatch(t, c, touch("Box", "a", uuid.New(), events...))
			for i := range n {
				if got := next(t, changes); got.Version != 2*(i+1) {
					t.Fatalf("change %d is version %d, want %d", i, got.Version, 2*(i+1))
				}
			}
			quiet(t, changes)
		})

		t.Run("the end of a watch", func(t *testing.T) {
			c := open(t, "watch_end")
			ctx, cancel := context.WithCancel(t.Context())
			cancelled, err := c.WatchChanges(ctx, ChangeFilter{})
			if err != nil {
				t.Fatal(err)
			}
			closed := watch(t, c, ChangeFilter{})
			ended := func(changes <-chan Change) {
				t.Helper()
				for {
					select {
					case _, ok := <-changes:
						if !ok {
							return
						}
					case <-time.After(20 * time.Second):
						t.Fatal("the channel is open")
					}
				}
			}
			cancel()
			ended(cancelled)
			dispatch(t, c, touch("Box", "a", uuid.New(), made)) // nobody receives it
			if err := c.Close(t.Context()); err != nil {
				t.Fatal(err)
			}
			ended(closed)
			if len(c.watchers) != 0 {
				t.Errorf("%d wakes are left", len(c.watchers))
			}
			if _, err := c.WatchChanges(t.Context(), ChangeFilter{}); !errors.Is(err, ErrClosed) {
				t.Errorf("WatchChanges after Close = %v, want ErrClosed", err)
			}
		})
	})
}
