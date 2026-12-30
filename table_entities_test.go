package loom

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/e2e"
)

// tableReads counts the statements that read Thing's table.
type tableReads struct {
	Storage
	n int
}

func (s *tableReads) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	if strings.Contains(sql, "loom_t_sqt_thing") {
		s.n++
	}
	return s.Storage.Query(ctx, sql, args...)
}

func (s *tableReads) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	if strings.Contains(sql, "loom_t_sqt_thing") {
		s.n++
	}
	return s.Storage.QueryRow(ctx, sql, args...)
}

// Entities reads the rows of a @table aggregate that no projection
// maintains, as it reads a projection's.
func TestProductGapG50(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := t.Context()
		open := func(reg *Registry) *Client {
			return openResourceTest(t, Config{DB: store.DB, SQLitePath: store.SQLitePath, Generation: -1, Registry: reg})
		}
		reg := sqtRegistry(sqtColumns)
		reg.Projections, reg.Tables = nil, reg.Tables[:1]
		c := open(reg)
		if err := c.Migrate(ctx); err != nil {
			t.Fatal(err)
		}
		set := func(c *Client, ns string, id uuid.UUID, name string) {
			t.Helper()
			opt := name + "?"
			state := sqtState{Name: name, N: 1 << 60, Score: 1.5, Done: true, Ref: uuid.New(),
				At: time.Date(2026, 3, 4, 5, 6, 7, 8000, time.UTC), Tags: []string{name}, Opt: &opt}
			if err := c.Dispatch(ctx, &sqtSetThing{NS: ns, ID: id, State: state}); err != nil {
				t.Fatal(err)
			}
		}
		first, second, unasked, shared, foreign, missing := uuid.New(), uuid.New(), uuid.New(), uuid.New(), uuid.New(), uuid.New()
		set(c, "a", first, "first")
		set(c, "a", second, "old")
		set(c, "a", second, "second")
		set(c, "a", unasked, "unasked")
		set(c, "a", shared, "shared in a")
		set(c, "b", shared, "shared in b")
		set(c, "b", foreign, "foreign")
		// the same database holds another service's rows
		otherReg := sqtRegistry(sqtColumns)
		otherReg.Service, otherReg.Projections, otherReg.Tables = "sqt2", nil, otherReg.Tables[:1]
		other := open(otherReg)
		otherService := uuid.New()
		set(other, "a", otherService, "other service")
		set(other, "a", first, "first of the other service")

		reads := &tableReads{Storage: c.db}
		c.db = reads
		got, err := c.Entities(ctx, "Thing", "a", []uuid.UUID{first, second, shared, foreign, otherService, missing, first})
		if err != nil {
			t.Fatal(err)
		}
		if reads.n != 1 {
			t.Fatalf("%d statements for one batch", reads.n)
		}
		names := map[uuid.UUID]string{}
		for id, state := range got {
			names[id] = state.(*sqtState).Name
		}
		if want := map[uuid.UUID]string{first: "first", second: "second", shared: "shared in a"}; !reflect.DeepEqual(names, want) {
			t.Fatalf("rows %v, want %v", names, want)
		}

		// every column decodes to the state the aggregate folds to, and
		// Entity answers each id as the batch does
		for id, state := range got {
			folded, _, err := c.Load(ctx, "Thing", "a", id)
			if err != nil {
				t.Fatal(err)
			}
			// as documents: the stores spell UTC differently
			row, rowErr := json.Marshal(state)
			want, wantErr := json.Marshal(folded)
			if rowErr != nil || wantErr != nil || string(row) != string(want) {
				t.Fatalf("row %s, folded %s: %v %v", row, want, rowErr, wantErr)
			}
			one, err := c.Entity(ctx, "Thing", "a", id)
			if err != nil || !reflect.DeepEqual(one, state) {
				t.Fatalf("Entity %#v, batch %#v: %v", one, state, err)
			}
		}
		for _, id := range []uuid.UUID{foreign, otherService, missing} {
			if state, err := c.Entity(ctx, "Thing", "a", id); err != nil || state != nil {
				t.Fatalf("Entity of an absent row: %#v, %v", state, err)
			}
		}

		// nothing found, and nothing asked: an empty map
		for _, ids := range [][]uuid.UUID{{missing, foreign}, nil} {
			if got, err := c.Entities(ctx, "Thing", "a", ids); err != nil || got == nil || len(got) != 0 {
				t.Fatalf("%d absent ids: %#v, %v", len(ids), got, err)
			}
		}

		// an aggregate without a table has no rows to read
		bare := sqtRegistry(sqtColumns)
		bare.Projections, bare.Tables = nil, nil
		if _, err := open(bare).Entities(ctx, "Thing", "a", []uuid.UUID{first}); err == nil {
			t.Fatal("Entities read an aggregate that has no @table")
		}
	})
}
