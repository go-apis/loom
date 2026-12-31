package e2e_test

import (
	"context"
	"fmt"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	loomgql "github.com/go-apis/loom/graphql"
	"github.com/go-apis/loom/internal/e2e"
)

// crateSpec is `type CrateSpec { label: string!, parts: [CratePart]!,
// spares: [CratePart]?, notes: [string], grid: [[string]]! }` as loom
// generates it: every list is a plain slice, whatever the schema says of it.
type crateSpec struct {
	Label  string      `json:"label"`
	Parts  []cratePart `json:"parts"`
	Spares []cratePart `json:"spares"`
	Notes  []string    `json:"notes"`
	Grid   [][]string  `json:"grid"`
}

// cratePart is `type CratePart { name: string!, tags: [string]!,
// aliases: [string]? }`.
type cratePart struct {
	Name    string   `json:"name"`
	Tags    []string `json:"tags"`
	Aliases []string `json:"aliases"`
}

// crateLoose has no TypeDef: Go pointer-ness says what is required.
type crateLoose struct {
	Must []string  `json:"must"`
	May  *[]string `json:"may"`
}

type crateState struct {
	Spec  *crateSpec  `json:"spec"`
	Loose *crateLoose `json:"loose"`
}

func (s *crateState) Fold(_ string, data any) error {
	if e, ok := data.(*cratePacked); ok {
		s.Spec, s.Loose = e.Spec, e.Loose
	}
	return nil
}

type cratePacked struct {
	Spec  *crateSpec  `json:"spec"`
	Loose *crateLoose `json:"loose"`
}

func (*cratePacked) LoomEvent() string { return "CratePacked" }

type packCrate struct {
	loom.CommandBase
	Spec  *crateSpec  `json:"spec"`
	Loose *crateLoose `json:"loose"`
}

func (*packCrate) LoomCommand() string { return "PackCrate" }

func crateRegistry() *loom.Registry {
	return &loom.Registry{
		Service: "crates",
		Aggregates: []*loom.AggregateDef{{
			Name:     "Crate",
			NewState: func() loom.AggregateState { return &crateState{} },
			Commands: []*loom.CommandDef{{
				Name: "PackCrate", New: func() loom.Command { return &packCrate{} }, Emits: []string{"CratePacked"},
				Handle: func(_ context.Context, _ loom.AggregateState, cmd loom.Command) ([]any, error) {
					c := cmd.(*packCrate)
					return []any{&cratePacked{Spec: c.Spec, Loose: c.Loose}}, nil
				},
			}},
		}},
		Events: []*loom.EventDef{{Name: "CratePacked", SchemaVersion: 1, New: func() any { return &cratePacked{} }}},
		Types: []*loom.TypeDef{
			{Name: "cratePart", Required: []string{"name", "tags"}},
			{Name: "crateSpec", Required: []string{"grid", "label", "parts"}},
		},
		Tables: []*loom.TableDef{versionTable("Crate", "loom_t_crates_crate",
			func(s loom.EntityState) []any {
				c := s.(*crateState)
				return []any{loom.JSONValue(c.Spec), loom.JSONValue(c.Loose)}
			},
			loom.TableColumn{Name: "spec", Type: "jsonb"}, loom.TableColumn{Name: "loose", Type: "jsonb"})},
	}
}

// TestProductGapG47 reads stored values whose nested lists are nil. A
// required one is [], an optional one null, and neither costs the caller
// the object around it.
func TestProductGapG47(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		t.Cleanup(cancel)
		cli, err := loom.New(loom.Config{DB: store.DB, SQLitePath: store.SQLitePath, Registry: crateRegistry()})
		if err != nil {
			t.Fatal(err)
		}
		if err := cli.Migrate(ctx); err != nil {
			t.Fatal(err)
		}
		if err := cli.Start(ctx, 20*time.Millisecond); err != nil {
			t.Fatal(err)
		}
		gateway, err := loomgql.New(loomgql.Config{Services: []*loom.Client{cli}})
		if err != nil {
			t.Fatal(err)
		}
		srv := httptest.NewServer(gateway)
		t.Cleanup(srv.Close)
		t.Cleanup(cancel) // ends the subscriptions before the server waits for them
		f := &versionFixture{ctx: ctx, cli: cli, url: srv.URL}

		type obj = map[string]any
		empty := []any{}
		for i, tc := range []struct {
			name  string
			spec  *crateSpec
			loose *crateLoose
			want  obj
		}{{
			name:  "nil lists",
			spec:  &crateSpec{Label: "bare"},
			loose: &crateLoose{},
			want: obj{
				"spec":  obj{"label": "bare", "parts": empty, "spares": nil, "notes": nil, "grid": empty},
				"loose": obj{"must": empty, "may": nil},
			},
		}, {
			name: "nil lists inside lists",
			spec: &crateSpec{Label: "deep", Parts: []cratePart{{Name: "bolt"}}, Spares: []cratePart{{Name: "nut"}},
				Grid: [][]string{nil, {"x"}}},
			want: obj{
				"spec": obj{
					"label":  "deep",
					"parts":  []any{obj{"name": "bolt", "tags": empty, "aliases": nil}},
					"spares": []any{obj{"name": "nut", "tags": empty, "aliases": nil}},
					"notes":  nil,
					"grid":   []any{empty, []any{"x"}},
				},
				"loose": nil,
			},
		}, {
			name: "empty and filled lists",
			spec: &crateSpec{Label: "full", Parts: []cratePart{{Name: "bolt", Tags: []string{"m4"}, Aliases: []string{}}},
				Spares: []cratePart{}, Notes: []string{"dry"}, Grid: [][]string{}},
			loose: &crateLoose{Must: []string{"a"}, May: &[]string{}},
			want: obj{
				"spec": obj{
					"label":  "full",
					"parts":  []any{obj{"name": "bolt", "tags": []any{"m4"}, "aliases": empty}},
					"spares": empty,
					"notes":  []any{"dry"},
					"grid":   empty,
				},
				"loose": obj{"must": []any{"a"}, "may": empty},
			},
		}} {
			t.Run(tc.name, func(t *testing.T) {
				id, ns := uuid.New(), fmt.Sprintf("crates%d", i)
				if err := cli.Dispatch(ctx, &packCrate{loom.CommandBase{AggregateID: id, Namespace: ns}, tc.spec, tc.loose}); err != nil {
					t.Fatal(err)
				}
				const fields = `{ spec { label parts { name tags aliases } spares { name tags aliases } notes grid } loose { must may } }`
				one := fmt.Sprintf(`(namespace: %q, id: %q) %s`, ns, id, fields)
				// versionResult fails on any error in the response
				got := map[string]any{
					"get":          f.query(t, `{ crate`+one+` }`)["crate"],
					"subscription": f.subscribe(t, `subscription { crateChanged`+one+` }`)(),
				}
				list := f.query(t, fmt.Sprintf(`{ crates(namespace: %q) %s }`, ns, fields))
				if rows, _ := list["crates"].([]any); len(rows) == 1 {
					got["list"] = rows[0]
				} else {
					t.Errorf("list: %v, want one row", list["crates"])
				}
				for from, v := range got {
					if !reflect.DeepEqual(v, tc.want) {
						t.Errorf("%s: %v\nwant %v", from, v, tc.want)
					}
				}
			})
		}

		// the served types say the same as the values
		t.Run("types", func(t *testing.T) {
			data := f.query(t, `{ __type(name: "crateSpec") { fields { name type { kind } } } }`)
			kinds := map[string]any{}
			for _, x := range data["__type"].(map[string]any)["fields"].([]any) {
				field := x.(map[string]any)
				kinds[field["name"].(string)] = field["type"].(map[string]any)["kind"]
			}
			want := map[string]any{"label": "NON_NULL", "parts": "NON_NULL", "spares": "LIST", "notes": "LIST", "grid": "NON_NULL"}
			if !reflect.DeepEqual(kinds, want) {
				t.Errorf("crateSpec fields: %v, want %v", kinds, want)
			}
		})
	})
}
