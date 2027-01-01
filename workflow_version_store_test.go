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
)

// versionedStore is what ADR 0022 adds to the store.
var versionedStore = struct {
	columns [][2]string
	tables  []string
}{
	[][2]string{
		{"loom_loop_due", "definition_version"}, {"loom_loop_due", "version_hold"},
		{"loom_operation_plans", "definition_version"}, {"loom_operation_plans", "advanced_by"},
		{"loom_operation_runs", "advanced_by"}, {"loom_operation_runs", "policy_revision"},
		{"loom_effects", "definition_version"},
	},
	[]string{"loom_delivery_versions", "loom_operation_migrations", "loom_workflow_audit"},
}

// v0223Schema takes the store back to the columns and tables of v0.223.0, as
// far as versions go.
func v0223Schema(t *testing.T, c *Client) {
	t.Helper()
	w05Exec(t, c, `DROP INDEX loom_loop_due_held`)
	for _, col := range versionedStore.columns {
		w05Exec(t, c, `ALTER TABLE `+col[0]+` DROP COLUMN `+col[1])
	}
	for _, table := range versionedStore.tables {
		w05Exec(t, c, `DROP TABLE `+table)
	}
}

// v0223Event, v0223Plan and v0223Run send the statements of v0.223.0, copied
// from its looprun.go, operation_plan.go and operation_run_store.go.
func v0223Event(t *testing.T, c *Client, ref ChildRef) {
	t.Helper()
	w05Exec(t, c, `
			INSERT INTO loom_loop_due (service, aggregate_type, namespace, aggregate_id, next_look, event_at, outside_at, event_version, outside_version)
			VALUES ($1,$2,$3,$4, clock_timestamp(), clock_timestamp(), CASE WHEN $6 THEN clock_timestamp() END, 1, CASE WHEN $6 THEN 1 ELSE 0 END)
			ON CONFLICT (service, aggregate_type, namespace, aggregate_id) DO UPDATE
			SET event_at = clock_timestamp(),
			    event_version = COALESCE(loom_loop_due.event_version, 1) + 1,
			    outside_at = CASE WHEN $6 THEN clock_timestamp() ELSE loom_loop_due.outside_at END,
			    outside_version = CASE WHEN $6 THEN COALESCE(loom_loop_due.outside_version, 1) + 1 ELSE loom_loop_due.outside_version END,
			    next_look = LEAST(loom_loop_due.next_look, clock_timestamp() + $5 * interval '1 microsecond')`,
		c.reg.Service, ref.Aggregate, ref.Namespace, ref.ID, LoopSoon.Microseconds(), true)
}

func v0223Plan(t *testing.T, c *Client, ref ChildRef, id string, plan []byte) {
	t.Helper()
	w05Exec(t, c, `INSERT INTO loom_operation_plans (service, aggregate_type, namespace, aggregate_id, operation_id, plan)
		VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT (service, aggregate_type, namespace, aggregate_id, operation_id) DO NOTHING`,
		c.reg.Service, ref.Aggregate, ref.Namespace, ref.ID, id, plan)
}

func v0223Run(t *testing.T, c *Client, ref ChildRef, id string, state []byte) {
	t.Helper()
	w05Exec(t, c, `INSERT INTO loom_operation_runs
			(service, aggregate_type, namespace, aggregate_id, operation_id, revision, joined, state)
			VALUES ($1,$2,$3,$4,$5,1,$6,$7)
			ON CONFLICT (service, aggregate_type, namespace, aggregate_id, operation_id) DO NOTHING`,
		c.reg.Service, ref.Aggregate, ref.Namespace, ref.ID, id, false, state)
}

// TestWorkflowVersionMigration: a store of v0.223.0 gets the columns and
// tables without a change to its rows, twice as well as once, and v0.223.0 can
// go on writing to it. What it writes has no version.
func TestWorkflowVersionMigration(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c := workflowClient(t, store)
		v0223Schema(t, c)
		ref := ChildRef{"Item", "ns", uuid.New()}
		v0223Event(t, c, ref)
		v0223Plan(t, c, ref, "A", []byte(`{"id":"A"}`))
		v0223Run(t, c, ref, "A", []byte(`{}`))

		rows := func() (out []string) {
			t.Helper()
			for _, q := range []string{
				`SELECT 'loop ' || CAST(aggregate_id AS text) || ' ' || CAST(next_look AS text) || ' ' || CAST(event_version AS text) || ' ' || CAST(waits AS text) FROM loom_loop_due ORDER BY 1`,
				`SELECT 'plan ' || CAST(aggregate_id AS text) || ' ' || operation_id || ' ' || CAST(length(plan) AS text) FROM loom_operation_plans ORDER BY 1`,
				`SELECT 'run ' || CAST(aggregate_id AS text) || ' ' || operation_id || ' ' || CAST(revision AS text) FROM loom_operation_runs ORDER BY 1`,
			} {
				found, err := c.db.Query(t.Context(), q)
				if err != nil {
					t.Fatal(err)
				}
				got, err := collectRows(found, func(row ScanRow) (s string, err error) { return s, row.Scan(&s) })
				if err != nil {
					t.Fatal(err)
				}
				out = append(out, got...)
			}
			return out
		}
		before := rows()
		if len(before) != 3 {
			t.Fatalf("seeded %v", before)
		}

		plan, err := c.MigrationPlan(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		var objects []string
		for _, change := range plan.Changes {
			objects = append(objects, change.Object)
		}
		want := append([]string{"loom_loop_due_held"}, versionedStore.tables...)
		for _, col := range versionedStore.columns {
			want = append(want, col[0]+"."+col[1])
		}
		for _, object := range want {
			if !slices.Contains(objects, object) {
				t.Errorf("the migration plan does not name %s: %v", object, plan.Changes)
			}
		}
		if plan.Status != "pending" {
			t.Errorf("the migration is not only additive: %s %v", plan.Status, plan.Changes)
		}

		for range 2 {
			if err := c.Migrate(t.Context()); err != nil {
				t.Fatal(err)
			}
			if plan, err := c.MigrationPlan(t.Context()); err != nil || plan.Status != "current" {
				t.Fatalf("the migration did not converge: %+v err=%v", plan, err)
			}
			if after := rows(); !slices.Equal(before, after) {
				t.Fatalf("the migration changed rows:\n%v\n%v", before, after)
			}
		}

		// v0.223.0 still runs: it updates its row, and creates others
		v0223Event(t, c, ref)
		later := ChildRef{"Item", "ns", uuid.New()}
		v0223Event(t, c, later)
		v0223Plan(t, c, later, "B", []byte(`{"id":"B"}`))
		v0223Run(t, c, later, "B", []byte(`{}`))
		if err := c.Migrate(t.Context()); err != nil {
			t.Fatal(err)
		}
		if n := len(rows()); n != 6 {
			t.Fatalf("%d rows, want 6", n)
		}
		for _, col := range versionedStore.columns {
			if n := countResource(t, c, `SELECT count(*) FROM `+col[0]+` WHERE `+col[1]+` IS NOT NULL`); n != 0 {
				t.Errorf("%d rows of v0.223.0 have a %s.%s", n, col[0], col[1])
			}
		}
	})
}

// loopVersion and planVersion are what the store holds, "null" for nothing.
func loopVersion(t *testing.T, c *Client, ref ChildRef) string {
	t.Helper()
	return storedVersion(t, c, `SELECT definition_version FROM loom_loop_due WHERE aggregate_type=$1 AND aggregate_id=$2`, ref.Aggregate, ref.ID)
}

func planVersion(t *testing.T, c *Client, ref ChildRef, id string) string {
	t.Helper()
	return storedVersion(t, c, `SELECT definition_version FROM loom_operation_plans WHERE aggregate_id=$1 AND operation_id=$2`, ref.ID, id)
}

func storedVersion(t *testing.T, c *Client, q string, args ...any) string {
	t.Helper()
	var v *int
	if err := c.db.QueryRow(t.Context(), q, args...).Scan(&v); err != nil {
		t.Fatal(err)
	}
	if v == nil {
		return "null"
	}
	return fmt.Sprint(*v)
}

// TestWorkflowVersionLegacyInstanceIsVersionOne: an instance without a version
// is at 1 and stays there. Every other keeps the version it was created with,
// and so does a plan, whatever the schema calls current later.
func TestWorkflowVersionLegacyInstanceIsVersionOne(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c := g02Client(t, store)
		ctx := t.Context()
		item := c.reg.Aggregates[0]
		at := w08StoreTime(t, c).Add(time.Hour).Truncate(time.Microsecond)
		plans := map[uuid.UUID]OperationPlan{}
		item.Look = func(ctx context.Context) ([]Command, error) {
			plan, ok := plans[LookingAt(ctx).ID]
			if !ok {
				return nil, nil
			}
			return nil, FreezeOperationPlan(ctx, plan)
		}
		event := func(ref ChildRef) {
			t.Helper()
			if err := c.Dispatch(ctx, &g02JoinedCommand{CommandBase{Namespace: ref.Namespace, AggregateID: ref.ID}}); err != nil {
				t.Fatal(err)
			}
		}
		begin := func() ChildRef {
			t.Helper()
			ref := ChildRef{"Item", "ns", uuid.New()}
			event(ref)
			return ref
		}
		freeze := func(ref ChildRef, id string) {
			t.Helper()
			plans = map[uuid.UUID]OperationPlan{ref.ID: g01Plan(id, at)}
			w04Exec(t, c, `UPDATE loom_loop_due SET next_look=$1`, at)
			w04Exec(t, c, `UPDATE loom_loop_due SET next_look=$1 WHERE aggregate_id=$2`, nowUTC().Add(-time.Minute), ref.ID)
			pollWorkflow(t, c, 1, 1)
			if d, ok := w04Due(t, c, ref); !ok || d.Failures != 0 {
				t.Fatalf("the look failed: %+v", d)
			}
		}
		want := func(what, got, want string) {
			t.Helper()
			if got != want {
				t.Errorf("%s has version %s, want %s", what, got, want)
			}
		}

		legacy, planless := ChildRef{"Item", "ns", uuid.New()}, ChildRef{"Item", "ns", uuid.New()}
		v0223Event(t, c, legacy)
		v0223Event(t, c, planless)
		undeclared := begin()
		want("an instance of a loop without @v", loopVersion(t, c, undeclared), "null")
		freeze(undeclared, "U")
		want("its plan", planVersion(t, c, undeclared, "U"), "null")

		item.Version = 1
		first := begin()
		freeze(first, "A")
		want("an instance that began at 1", loopVersion(t, c, first), "1")
		want("its plan", planVersion(t, c, first, "A"), "1")
		readPlan := func() []byte {
			t.Helper()
			raw, err := c.readOperationPlan(ctx, c.db, first.Aggregate, first.Namespace, first.ID, "A")
			if err != nil {
				t.Fatal(err)
			}
			return raw
		}
		frozen := readPlan()

		item.Version = 2
		item.Looks = map[int]LookFunc{1: func(ctx context.Context) ([]Command, error) { return item.Look(ctx) }}
		for _, ref := range []ChildRef{legacy, undeclared, first} {
			event(ref)
			if err := c.Wait(ctx, ref.Aggregate, ref.Namespace, ref.ID, Wait{Name: "answer", Owner: "operators", Deadline: at}); err != nil {
				t.Fatal(err)
			}
		}
		freeze(legacy, "L")
		want("an instance from before versions", loopVersion(t, c, legacy), "null")
		want("a plan that it freezes later", planVersion(t, c, legacy, "L"), "null")
		freeze(undeclared, "U")
		want("an instance from before @v", loopVersion(t, c, undeclared), "null")
		freeze(first, "A") // the same plan again
		want("an instance that began at 1", loopVersion(t, c, first), "1")
		want("its plan, proposed again", planVersion(t, c, first, "A"), "1")
		if got := readPlan(); !reflect.DeepEqual(got, frozen) {
			t.Errorf("the plan's bytes changed: %s, then %s", frozen, got)
		}
		freeze(first, "B")
		want("a second plan of the instance at 1", planVersion(t, c, first, "B"), "1")

		// each of the inserts that create a row pins the current version
		second := begin()
		want("an instance created by an event", loopVersion(t, c, second), "2")
		freeze(second, "C")
		want("its plan", planVersion(t, c, second, "C"), "2")
		waited, asked, noted := ChildRef{"Item", "ns", uuid.New()}, ChildRef{"Item", "ns", uuid.New()}, ChildRef{"Item", "ns", uuid.New()}
		if err := c.Wait(ctx, "Item", "ns", waited.ID, Wait{Name: "answer", Owner: "operators", Deadline: at}); err != nil {
			t.Fatal(err)
		}
		want("an instance created by a wait", loopVersion(t, c, waited), "2")
		if err := c.AskApproval(ctx, "Item", "ns", asked.ID, Approval{Name: "ship", What: "Ship it?", Role: "owner", Deadline: at, AtDeadline: "expire"}); err != nil {
			t.Fatal(err)
		}
		want("an instance created by an approval", loopVersion(t, c, asked), "2")
		tx, err := c.db.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(ctx)
		if err := c.noteParent(ctx, tx, noted, []ChildNote{{ChildRef: first, What: ChildDone, At: nowUTC()}}); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		want("a parent created by a child's note", loopVersion(t, c, noted), "2")

		// LookDone ends the work. What comes after it is new, but for a plan that is still open
		look := item.Look
		item.Look = func(ctx context.Context) ([]Command, error) { LookDone(ctx); return nil, nil }
		w04Exec(t, c, `UPDATE loom_loop_due SET next_look=$1`, at)
		w04Exec(t, c, `UPDATE loom_loop_due SET waits='[]', next_look=$1 WHERE aggregate_id=$2 OR aggregate_id=$3`, nowUTC().Add(-time.Minute), legacy.ID, planless.ID)
		pollWorkflow(t, c, 2, 2)
		item.Look = look
		for _, ref := range []ChildRef{legacy, planless} {
			if _, there := w04Due(t, c, ref); there {
				t.Fatal("the loop did not end")
			}
			event(ref)
		}
		want("an instance that began again after LookDone", loopVersion(t, c, planless), "2")
		want("one that left a plan without a run", loopVersion(t, c, legacy), "1")
	})
}

// TestWorkflowVersionFloorRefusesAnOlderLoom: the first build that declares a
// version leaves its release in loom_event_floors, and an older build that
// states a release does not start. checkFloor has not changed since v0.223.0,
// so a build without versions stands for that release here.
func TestWorkflowVersionFloorRefusesAnOlderLoom(t *testing.T) {
	look := func(context.Context) ([]Command, error) { return nil, nil }
	react := func(context.Context, *Event) ([]Command, error) { return nil, nil }
	registry := func(loop, process int) *Registry {
		return &Registry{Service: "workflow",
			Aggregates: []*AggregateDef{{Name: "Item", Look: look, Version: loop}},
			Processes:  []*ReactorDef{{Name: "notify", From: FromOrigin, Events: []string{"Paid"}, React: react, Version: process}},
			Events:     []*EventDef{{Name: "Paid", New: func() any { return &struct{}{} }}},
		}
	}
	w05Stores(t, func(t *testing.T, store string) {
		for _, tc := range []struct {
			name          string
			loop, process int
		}{{"loop", 1, 0}, {"process", 0, 1}} {
			t.Run(tc.name, func(t *testing.T) {
				base := workflowClient(t, store)
				ctx := t.Context()
				old, declares := registry(0, 0), registry(tc.loop, tc.process)
				open := func(reg *Registry, release int64) *Client {
					t.Helper()
					c, err := New(Config{DB: base.pool, SQLitePath: base.sqlitePath, Registry: reg, Generation: -1, Release: release})
					if err != nil {
						t.Fatal(err)
					}
					c.release = release // whatever LOOM_RELEASE says
					return c
				}
				closed := func(c *Client) {
					t.Helper()
					end, cancel := context.WithTimeout(context.WithoutCancel(ctx), 20*time.Second)
					defer cancel()
					if err := c.Close(end); err != nil {
						t.Fatal(err)
					}
				}
				start := func(reg *Registry, release int64) error {
					t.Helper()
					c := open(reg, release)
					defer closed(c)
					return c.Start(ctx, 50*time.Millisecond)
				}
				floors := func() map[string]int64 {
					t.Helper()
					found, err := base.EventFloors(ctx)
					if err != nil {
						t.Fatal(err)
					}
					out := map[string]int64{}
					for _, f := range found {
						out[f.EventType] = f.Release
					}
					return out
				}
				starts := func(reg *Registry, release int64) {
					t.Helper()
					if err := start(reg, release); err != nil {
						t.Fatalf("release %d did not start: %v", release, err)
					}
				}

				starts(old, 3)
				starts(declares, 0)
				if got := floors(); len(got) != 0 {
					t.Fatalf("no build that declares a version stated a release, and the floors are %v", got)
				}
				// not protected: the build that declared versions stated no release
				starts(old, 3)

				// a deploy migrates while the old build still runs, and may restart
				migrates := open(declares, 5)
				if err := migrates.Migrate(ctx); err != nil {
					t.Fatal(err)
				}
				closed(migrates)
				starts(old, 3)

				starts(declares, 5)
				want := map[string]int64{workflowVersionFloor: 5}
				if got := floors(); !reflect.DeepEqual(got, want) {
					t.Fatalf("floors %v, want %v", got, want)
				}
				err := start(old, 3)
				var floor *FloorError
				if !errors.As(err, &floor) {
					t.Fatalf("an older build started: %v", err)
				}
				if *floor != (FloorError{Service: "workflow", Release: 3, Floor: 5, EventType: workflowVersionFloor}) {
					t.Errorf("the refusal: %+v", floor)
				}
				for _, part := range []string{"release 3 cannot start", "workflow versions (@v)", "Start release 5 or newer"} {
					if !strings.Contains(err.Error(), part) {
						t.Errorf("the refusal does not say %q: %v", part, err)
					}
				}
				starts(old, 0) // it states no release, so nothing protects the service
				starts(declares, 5)
				starts(declares, 9)
				if got := floors(); !reflect.DeepEqual(got, want) {
					t.Errorf("a later release moved the floor: %v", got)
				}
			})
		}

		// A client that is never started creates versioned work as well. The
		// floor is there before it, also if the first unit of work fails.
		t.Run("dispatch without Start", func(t *testing.T) {
			c := g02Client(t, store)
			ctx := t.Context()
			c.release = 5
			c.reg.Aggregates[0].Version = 1
			record := c.reg.Aggregates[0].Commands[0]
			handle := record.Handle
			refused := errors.New("refused")
			record.Handle = func(context.Context, AggregateState, Command) ([]any, error) { return nil, refused }
			cmd := &g02JoinedCommand{CommandBase{Namespace: "ns", AggregateID: uuid.New()}}
			if err := c.Dispatch(ctx, cmd); !errors.Is(err, refused) {
				t.Fatal(err)
			}
			held := func() int {
				t.Helper()
				return countResource(t, c, `SELECT count(*) FROM loom_event_floors WHERE event_type=$1 AND release=5`, workflowVersionFloor)
			}
			if held() != 1 {
				t.Error("no floor after a dispatch that failed")
			}
			record.Handle = handle
			if _, err := c.Reset(ctx); err != nil {
				t.Fatal(err)
			}
			if err := c.Dispatch(ctx, cmd); err != nil {
				t.Fatal(err)
			}
			if held() != 1 {
				t.Error("no floor for the first work after a Reset")
			}
		})
	})
}
