package e2e_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	loomgql "github.com/go-apis/loom/graphql"
	"github.com/go-apis/loom/internal/e2e"
)

// A Novel names its Writer, whose name a subscriber to the novel shows. Each
// has a shelf, by which the lists of this test are told apart.
type writerSaved struct {
	Name string `json:"name"`
	Bio  string `json:"bio"`
}

func (*writerSaved) LoomEvent() string { return "WriterSaved" }

type saveWriter struct {
	loom.CommandBase
	Name string `json:"name"`
	Bio  string `json:"bio"`
}

func (*saveWriter) LoomCommand() string { return "SaveWriter" }

type writerState struct {
	Name string `json:"name"`
	Bio  string `json:"bio"`
}

func (s *writerState) Fold(_ string, data any) error {
	if e, ok := data.(*writerSaved); ok {
		s.Name, s.Bio = e.Name, e.Bio
	}
	return nil
}

type novelSaved struct {
	Title    string `json:"title"`
	WriterID string `json:"writer_id"`
	Shelf    string `json:"shelf"`
}

func (*novelSaved) LoomEvent() string { return "NovelSaved" }

type saveNovel struct {
	loom.CommandBase
	Title    string `json:"title"`
	WriterID string `json:"writer_id"`
	Shelf    string `json:"shelf"`
}

func (*saveNovel) LoomCommand() string { return "SaveNovel" }

type novelState struct {
	Title    string `json:"title"`
	WriterID string `json:"writer_id"`
	Shelf    string `json:"shelf"`
}

func (s *novelState) Fold(_ string, data any) error {
	if e, ok := data.(*novelSaved); ok {
		s.Title, s.WriterID, s.Shelf = e.Title, e.WriterID, e.Shelf
	}
	return nil
}

func joinedRegistry() *loom.Registry {
	own := func(evt *loom.Event) uuid.UUID { return evt.AggregateID }
	return &loom.Registry{
		Service: "novels",
		Aggregates: []*loom.AggregateDef{{
			Name:     "Writer",
			NewState: func() loom.AggregateState { return &writerState{} },
			Commands: []*loom.CommandDef{{
				Name: "SaveWriter", New: func() loom.Command { return &saveWriter{} }, Emits: []string{"WriterSaved"},
				Handle: func(_ context.Context, _ loom.AggregateState, cmd loom.Command) ([]any, error) {
					c := cmd.(*saveWriter)
					return []any{&writerSaved{Name: c.Name, Bio: c.Bio}}, nil
				},
			}},
		}, {
			Name:     "Novel",
			NewState: func() loom.AggregateState { return &novelState{} },
			Commands: []*loom.CommandDef{{
				Name: "SaveNovel", New: func() loom.Command { return &saveNovel{} }, Emits: []string{"NovelSaved"},
				Handle: func(_ context.Context, _ loom.AggregateState, cmd loom.Command) ([]any, error) {
					c := cmd.(*saveNovel)
					return []any{&novelSaved{Title: c.Title, WriterID: c.WriterID, Shelf: c.Shelf}}, nil
				},
			}},
		}},
		Projections: []*loom.ProjectionDef{
			{Name: "WriterCards", Events: []string{"WriterSaved"}, Entity: "WriterCard", EntityID: own,
				NewState: func() loom.EntityState { return &writerState{} }},
			{Name: "NovelCards", Events: []string{"NovelSaved"}, Entity: "NovelCard", EntityID: own,
				NewState: func() loom.EntityState { return &novelState{} }},
		},
		Joins: []*loom.JoinDef{
			{OnEntity: "NovelCard", Field: "writer", Entity: "WriterCard", Via: "writer_id"},
			{OnEntity: "WriterCard", Field: "novels", Entity: "NovelCard", List: true, Via: "writer_id"},
		},
		Events: []*loom.EventDef{
			{Name: "WriterSaved", SchemaVersion: 1, New: func() any { return &writerSaved{} }},
			{Name: "NovelSaved", SchemaVersion: 1, New: func() any { return &novelSaved{} }},
		},
	}
}

type joinedFixture struct {
	*subFixture
	// desk is what the hand-written join answers, the same document to all.
	desk atomic.Pointer[map[string]any]
	// down fails the hand-written join.
	down atomic.Bool
}

func newJoinedFixture(t *testing.T, store e2e.ResourceStore) *joinedFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	cli, err := loom.New(loom.Config{DB: store.DB, SQLitePath: store.SQLitePath, Registry: joinedRegistry()})
	if err != nil {
		t.Fatal(err)
	}
	if err := cli.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := cli.Start(ctx, 20*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	f := &joinedFixture{subFixture: &subFixture{ctx: ctx, cli: cli}}
	f.sit("north")
	gateway, err := loomgql.New(loomgql.Config{
		Services: []*loom.Client{cli},
		Joins: []loomgql.Join{{
			OnType: "NovelCard", Field: "editor", Returns: "WriterCard",
			Resolve: func(context.Context, map[string]any) (any, error) {
				if f.down.Load() {
					return nil, errors.New("no editor answers")
				}
				return *f.desk.Load(), nil
			},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(gateway)
	t.Cleanup(srv.Close)
	t.Cleanup(cancel) // ends the subscriptions before the server waits for them
	f.url = srv.URL
	return f
}

func (f *joinedFixture) sit(name string) {
	f.desk.Store(&map[string]any{"id": uuid.NewString(), "namespace": "default", "name": name, "bio": ""})
}

// writer and novel save one, and wait until its card has it.
func (f *joinedFixture) writer(t *testing.T, id uuid.UUID, name, bio string) {
	t.Helper()
	if err := f.cli.Dispatch(f.ctx, &saveWriter{loom.CommandBase{AggregateID: id, Namespace: "default"}, name, bio}); err != nil {
		t.Fatal(err)
	}
	f.shows(t, "WriterCard", id, &writerState{name, bio})
}

func (f *joinedFixture) novel(t *testing.T, id uuid.UUID, title string, writer uuid.UUID, shelf string) {
	t.Helper()
	if err := f.cli.Dispatch(f.ctx, &saveNovel{loom.CommandBase{AggregateID: id, Namespace: "default"}, title, writer.String(), shelf}); err != nil {
		t.Fatal(err)
	}
	f.shows(t, "NovelCard", id, &novelState{title, writer.String(), shelf})
}

func (f *joinedFixture) shows(t *testing.T, entity string, id uuid.UUID, want loom.EntityState) {
	t.Helper()
	for {
		got, err := f.cli.Entity(f.ctx, entity, "default", id)
		if err != nil {
			t.Fatal(err)
		}
		if reflect.DeepEqual(got, want) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// is wants the next payload to be this JSON.
func (s *subStream) is(want string) {
	s.t.Helper()
	var doc any
	if err := json.Unmarshal([]byte(want), &doc); err != nil {
		s.t.Fatal(err)
	}
	if got := s.next(); !reflect.DeepEqual(got, doc) {
		raw, _ := json.Marshal(got)
		s.t.Fatalf("sent %s\nwant %s", raw, want)
	}
}

// A subscription that selects a field of a joined record is sent the record
// again when that field alone changes.
func TestProductGapG68(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		f := newJoinedFixture(t, store)
		for _, form := range []struct {
			name, open string
			// first and again are the payloads with a row, at first and later
			first, again string
		}{
			{"changed", `novelCardChanged(namespace: "default", id: "%[1]s") { %[2]s }`, `%s`, `%s`},
			{"list", `novelCardsChanged(namespace: "default", where: [{field: "shelf", op: EQ, value: "%[1]s"}]) { %[2]s }`, `[%s]`, `[%s]`},
			{"paged", `novelCardsPaged(namespace: "default", where: [{field: "shelf", op: EQ, value: "%[1]s"}]) { page rows { %[2]s } more }`,
				`{"page": 1, "rows": [%s], "more": false}`, `{"page": 1, "rows": [%s], "more": false}`},
			{"delta", `novelCardsDelta(namespace: "default", where: [{field: "shelf", op: EQ, value: "%[1]s"}]) { changes { change row { %[2]s } } more }`,
				`{"changes": [{"change": "ADDED", "row": %s}], "more": false}`, `{"changes": [{"change": "CHANGED", "row": %s}], "more": false}`},
		} {
			t.Run(form.name, func(t *testing.T) {
				begin := func(t *testing.T, fields, row string) (id, writer uuid.UUID, s *subStream, sent func(string)) {
					t.Helper()
					id, writer = uuid.New(), uuid.New()
					f.writer(t, writer, "Ann", "")
					f.novel(t, id, "Dust", writer, id.String())
					s = f.open(t, fmt.Sprintf(form.open, id, fields), nil)
					s.is(fmt.Sprintf(form.first, row))
					return id, writer, s, func(row string) {
						t.Helper()
						s.is(fmt.Sprintf(form.again, row))
					}
				}
				t.Run("the parent alone", func(t *testing.T) {
					id, writer, _, sent := begin(t, `title writer { name }`, `{"title": "Dust", "writer": {"name": "Ann"}}`)
					f.writer(t, writer, "Beth", "")
					sent(`{"title": "Dust", "writer": {"name": "Beth"}}`)
					// what is not selected of it is no change, and nothing is
					// sent twice: over more than one look, the next payload
					// is the next change
					f.writer(t, writer, "Beth", "born in Bern")
					time.Sleep(2500 * time.Millisecond)
					f.writer(t, writer, "Ann", "born in Bern")
					sent(`{"title": "Dust", "writer": {"name": "Ann"}}`)
					f.novel(t, id, "Ash", writer, id.String())
					sent(`{"title": "Ash", "writer": {"name": "Ann"}}`)
				})
				t.Run("aliases, fragments and joins of joins", func(t *testing.T) {
					_, writer, s, sent := begin(t,
						`... on NovelCard { by: writer { name } } about: writer { bio @include(if: true) name @skip(if: true) novels { title writer { name } } }`,
						`{"by": {"name": "Ann"}, "about": {"bio": "", "novels": [{"title": "Dust", "writer": {"name": "Ann"}}]}}`)
					f.writer(t, writer, "Ann", "shy")
					sent(`{"by": {"name": "Ann"}, "about": {"bio": "shy", "novels": [{"title": "Dust", "writer": {"name": "Ann"}}]}}`)
					f.novel(t, uuid.New(), "Rust", writer, "another") // only the join of the join has it
					event, data := readSSE(t, s.scanner)
					if event != "next" || !strings.Contains(data, `"Dust"`) || !strings.Contains(data, `"Rust"`) {
						t.Fatalf("novel added to the writer's: %q %s", event, data)
					}
				})
				t.Run("hand-written, and failing", func(t *testing.T) {
					f.sit("north")
					_, _, s, sent := begin(t, `title editor { name }`, `{"title": "Dust", "editor": {"name": "north"}}`)
					f.sit("south")
					sent(`{"title": "Dust", "editor": {"name": "south"}}`)
					f.down.Store(true)
					event, data := readSSE(t, s.scanner)
					f.down.Store(false)
					if event != "next" || !strings.Contains(data, `"editor":null`) || !strings.Contains(data, "no editor answers") {
						t.Fatalf("failing join: %q %s", event, data)
					}
					sent(`{"title": "Dust", "editor": {"name": "south"}}`)
				})
			})
		}
		t.Run("every commit to the row beside a joined field", f.joinedCommits)
	})
}

// A delta that follows a joined field still has each commit to the row, once
// and in order.
func (f *joinedFixture) joinedCommits(t *testing.T) {
	id, writer := uuid.New(), uuid.New()
	f.writer(t, writer, "Ann", "")
	f.novel(t, id, "0", writer, id.String())
	s := f.open(t, fmt.Sprintf(`novelCardsDelta(namespace: "default", where: [{field: "shelf", op: EQ, value: "%s"}]) { changes { change row { title writer { name } } } more }`, id), nil)
	s.is(`{"changes": [{"change": "ADDED", "row": {"title": "0", "writer": {"name": "Ann"}}}], "more": false}`)
	want := []string{"CHANGED 1", "CHANGED 2", "CHANGED 1", "CHANGED 3"}
	for _, w := range want {
		f.novel(t, id, strings.TrimPrefix(w, "CHANGED "), writer, id.String())
	}
	var got []string
	for len(got) < len(want) {
		for _, c := range s.next().(map[string]any)["changes"].([]any) {
			c := c.(map[string]any)
			got = append(got, fmt.Sprintf("%v %v", c["change"], c["row"].(map[string]any)["title"]))
		}
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("sent %q, want %q", got, want)
	}
	f.writer(t, writer, "Beth", "")
	s.is(`{"changes": [{"change": "CHANGED", "row": {"title": "3", "writer": {"name": "Beth"}}}], "more": false}`)
}
