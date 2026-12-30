package loom

import (
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
)

// stampTable is a sqt table with a second, nullable timestamp column, so
// both a time.Time and a *time.Time are written. A state named "never" has
// none.
func stampTable(entity, name string) *TableDef {
	def := sqtTable(entity, name, append(slices.Clone(sqtColumns), TableColumn{Name: "seen", Type: "timestamptz"}), nil)
	def.Values = func(state EntityState) []any {
		s := state.(*sqtState)
		seen := &s.At
		if s.Name == "never" {
			seen = nil
		}
		return append(sqtValues(state), seen)
	}
	return def
}

// A timestamp finer than a microsecond is the same instant in a @table row
// whichever write put it there: the projection's batch, first and on every
// rebuild, the command's mirror, or a loom from before the batch, which
// bound each row's values to the single-row upsert.
func TestProductGapG52(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		ctx := t.Context()
		cfg := g07Config(t, store)
		cfg.Registry.Tables = []*TableDef{
			stampTable("Thing", "loom_t_sqt_thing"),
			stampTable("ThingView", "loom_t_sqt_thing_view"),
		}
		c := g07Migrate(t, cfg)
		thing, view := c.tables["Thing"], c.tables["ThingView"]

		whole := time.Date(2026, 3, 4, 5, 6, 7, 123456000, time.UTC)
		old := time.Date(1969, 7, 20, 20, 17, 40, 123456000, time.UTC)
		type stamped struct {
			id    uuid.UUID
			state sqtState
			want  time.Time
		}
		var rows []stamped
		for _, r := range []struct {
			name     string
			at, want time.Time
		}{
			{"900ns", whole.Add(900), whole},
			{"half", whole.Add(500), whole},
			{"whole", whole, whole},
			{"last of a second", whole.Truncate(time.Second).Add(time.Second - 1), whole.Truncate(time.Second).Add(time.Second - time.Microsecond)},
			{"before 1970", old.Add(900), old},
			{"zoned", whole.Add(900).In(time.FixedZone("", 10*60*60)), whole},
			{"never", whole.Add(900), whole},
		} {
			state := g07State(r.name)
			state.At = r.at
			rows = append(rows, stamped{uuid.New(), state, r.want})
		}

		// a column in Unix microseconds, as SQLite stores it
		micros := func(col string) string {
			if store == "sqlite" {
				return quoteIdent(col)
			}
			return `(extract(epoch FROM ` + quoteIdent(col) + `) * 1000000)::bigint`
		}
		check := func(when string, ts *tableSQL, service string) {
			t.Helper()
			for _, r := range rows {
				var at int64
				var seen *int64
				if err := c.db.QueryRow(ctx, `SELECT `+micros("at")+`, `+micros("seen")+` FROM `+ts.def.Name+` WHERE service=$1 AND namespace='a' AND id=$2`,
					service, r.id).Scan(&at, &seen); err != nil {
					t.Fatalf("%s: %s: %v", when, r.state.Name, err)
				}
				if at != r.want.UnixMicro() {
					t.Errorf("%s: %s: at is %s, want %s", when, r.state.Name, time.UnixMicro(at).UTC(), r.want)
				}
				if r.state.Name == "never" {
					if seen != nil {
						t.Errorf("%s: never: seen is %d, want null", when, *seen)
					}
				} else if seen == nil {
					t.Errorf("%s: %s: seen is null, want %s", when, r.state.Name, r.want)
				} else if *seen != r.want.UnixMicro() {
					t.Errorf("%s: %s: seen is %s, want %s", when, r.state.Name, time.UnixMicro(*seen).UTC(), r.want)
				}
			}
		}

		for _, r := range rows {
			// as an older loom wrote it: the state's own values, bound
			if _, err := c.db.Exec(ctx, view.upsert, append([]any{"legacy", "a", r.id}, view.def.Values(&r.state)...)...); err != nil {
				t.Fatal(err)
			}
			// the bound write hands the driver whole microseconds, so what
			// is stored does not rest on how the driver drops the rest
			given := r.state.At
			args, err := view.upsertArgs("sqt", "a", r.id, &r.state)
			if err != nil {
				t.Fatal(err)
			}
			for i, col := range view.def.Columns {
				at, ok := args[3+i].(time.Time)
				if p, isPtr := args[3+i].(*time.Time); isPtr && p != nil {
					at, ok = *p, true
				}
				if col.Type == "timestamptz" && ok && !at.Equal(r.want) {
					t.Errorf("bound %s of %s is %s, want %s", col.Name, r.state.Name, at, r.want)
				}
			}
			if r.state.At != given {
				t.Errorf("binding %s changed the state's time to %s", r.state.Name, r.state.At)
			}
			if err := c.Dispatch(ctx, &sqtSetThing{NS: "a", ID: r.id, State: r.state}); err != nil {
				t.Fatal(err)
			}
		}
		check("legacy", view, "legacy")
		check("mirror", thing, "sqt")
		sqtCatchUp(t, ctx, c)
		check("projection", view, "sqt")
		for range 2 {
			if err := c.Rebuild(ctx, "ThingViews"); err != nil {
				t.Fatal(err)
			}
			sqtCatchUp(t, ctx, c)
			check("rebuild", view, "sqt")
			if err := c.RebuildOnline(ctx, "ThingViews", nil); err != nil {
				t.Fatal(err)
			}
			check("online rebuild", view, "sqt")
		}
	})
}
