package loom

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
)

// retentionAggState is Workflow's dispatch-time state; unused by this
// test (events are appended directly with appendEvents, never
// Dispatched) but AggregateDef.NewState is still read by other registry
// paths, so it must not be nil.
type retentionAggState struct{}

func (*retentionAggState) Fold(string, any) error { return nil }

// retentionEntityState is the Workflows projection's read model: just
// enough to prove Rebuild actually folded the Started event again.
type retentionEntityState struct {
	Started bool
}

func (s *retentionEntityState) Fold(eventType string, _ any) error {
	if eventType == "Started" {
		s.Started = true
	}
	return nil
}

func retentionTestRegistry(service string) *Registry {
	return &Registry{
		Service: service,
		Aggregates: []*AggregateDef{{
			Name:     "Workflow",
			NewState: func() AggregateState { return &retentionAggState{} },
			// a non-nil Look is what makes Workflow a @loop aggregate —
			// the only kind this item's retention sweep ever touches
			Look: func(context.Context) ([]Command, error) { return nil, nil },
		}},
		Events: []*EventDef{{
			Name: "Started",
			New:  func() any { return &struct{}{} },
		}},
		Projections: []*ProjectionDef{{
			Name:     "Workflows",
			Events:   []string{"Started"},
			Entity:   "Workflow",
			NewState: func() EntityState { return &retentionEntityState{} },
			EntityID: func(evt *Event) uuid.UUID { return evt.AggregateID },
		}},
	}
}

// newRetentionTestClient builds a migrated SQLite Client with
// retentionTestRegistry and the given retention.
func newRetentionTestClient(t *testing.T, path string, retention time.Duration) *Client {
	t.Helper()
	c, err := New(Config{SQLitePath: path, Registry: retentionTestRegistry("retention-test"), Retention: retention})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx := context.Background()
	if err := c.Migrate(ctx); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	return c
}

// startWorkflow appends one Started event for a fresh Workflow instance
// at `at`, which also creates its loom_loop_due row (noteLoopEvents) —
// the live signal a real look holds until it is done for good.
func startWorkflow(t *testing.T, ctx context.Context, c *Client, namespace string, at time.Time) (uuid.UUID, int64) {
	t.Helper()
	id := uuid.New()
	tx, err := c.db.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	evt := &Event{
		Service:       c.reg.Service,
		Namespace:     namespace,
		AggregateType: "Workflow",
		AggregateID:   id,
		Version:       1,
		Type:          "Started",
		SchemaVersion: 1,
		At:            at,
		Data:          map[string]any{},
	}
	if err := c.appendEvents(ctx, tx, []*Event{evt}); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("append: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
	return id, evt.GlobalSeq
}

// endLook deletes namespace/id's loom_loop_due row, exactly what
// looprun.go's LookDone does once nothing is left to act on — the only
// signal sweepRetention has for "this instance's look is done for
// good", as opposed to merely parked.
func endLook(t *testing.T, ctx context.Context, c *Client, namespace string, id uuid.UUID) {
	t.Helper()
	if _, err := c.db.Exec(ctx, `
		DELETE FROM loom_loop_due WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4`,
		c.reg.Service, "Workflow", namespace, id); err != nil {
		t.Fatalf("end look: %v", err)
	}
}

// addInstanceRows gives namespace/id one wait of each kind, one timer,
// one journal row tied to seq (its Started event's global_seq) and a
// snapshot — the whole surface removeEndedInstance must clear for an
// ended instance, and must leave alone for anything else.
func addInstanceRows(t *testing.T, ctx context.Context, c *Client, namespace string, id uuid.UUID, seq int64) {
	t.Helper()
	future := nowUTC().Add(time.Hour)
	if _, err := c.db.Exec(ctx, `
		INSERT INTO loom_approvals (service, aggregate_type, namespace, aggregate_id, name, what, role, deadline, at_deadline)
		VALUES ($1,'Workflow',$2,$3,'approve','ship','ops',$4,'deny')`,
		c.reg.Service, namespace, id, future); err != nil {
		t.Fatalf("insert approval: %v", err)
	}
	if _, err := c.db.Exec(ctx, `
		INSERT INTO loom_agents (service, aggregate_type, namespace, aggregate_id, name, kind, deadline)
		VALUES ($1,'Workflow',$2,$3,'review','task',$4)`,
		c.reg.Service, namespace, id, future); err != nil {
		t.Fatalf("insert agent: %v", err)
	}
	if _, err := c.db.Exec(ctx, `
		INSERT INTO loom_timers (service, namespace, key, command_type, command, meta, fire_at)
		VALUES ($1,$2,$3,'Poke','{}','{}',$4)`,
		c.reg.Service, namespace, "Poke/"+namespace+"/"+id.String(), future); err != nil {
		t.Fatalf("insert timer: %v", err)
	}
	if _, err := c.db.Exec(ctx, `
		INSERT INTO loom_effects (service, scope, key, status)
		VALUES ($1,$2,'once','done')`,
		c.reg.Service, effectScopeFor(c.reg.Service, seq)); err != nil {
		t.Fatalf("insert effect: %v", err)
	}
	if _, err := c.db.Exec(ctx, `
		INSERT INTO loom_snapshots (service, namespace, aggregate_type, aggregate_id, version, state)
		VALUES ($1,$2,'Workflow',$3,1,'{}')`,
		c.reg.Service, namespace, id); err != nil {
		t.Fatalf("insert snapshot: %v", err)
	}
}

// effectScopeFor mirrors withEffectScope's shape (effects.go): a
// journal row's scope ends with ":" and the triggering event's
// global_seq, never the instance directly.
func effectScopeFor(service string, seq int64) string {
	return "process:Reviewer/" + service + ":" + strconv.FormatInt(seq, 10)
}

func countRows(t *testing.T, ctx context.Context, c *Client, table, where string, args ...any) int {
	t.Helper()
	var n int
	if err := c.db.QueryRow(ctx, `SELECT count(*) FROM `+table+` WHERE `+where, args...).Scan(&n); err != nil {
		t.Fatalf("count %s: %v", table, err)
	}
	return n
}

// TestSQLiteRetentionRemovesOnlyEndedInstances is acceptance check 7:
// with Config.Retention set, an ended-before-the-window instance is
// gone — its events, snapshot, waits and journal rows — while one
// ended within the window and one still live keep every row; a
// restart and a projection rebuild both still work afterward; with no
// Config.Retention set, the sweep removes nothing; and repeated
// add-and-remove rounds stop growing the file.
func TestSQLiteRetentionRemovesOnlyEndedInstances(t *testing.T) {
	ctx := context.Background()

	t.Run("sweep removes only what ended before the window", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "loom.db")
		c := newRetentionTestClient(t, path, 24*time.Hour)

		now := nowUTC()
		oldID, oldSeq := startWorkflow(t, ctx, c, "default", now.Add(-10*24*time.Hour))
		addInstanceRows(t, ctx, c, "default", oldID, oldSeq)
		endLook(t, ctx, c, "default", oldID)

		recentID, recentSeq := startWorkflow(t, ctx, c, "default", now.Add(-time.Hour))
		addInstanceRows(t, ctx, c, "default", recentID, recentSeq)
		endLook(t, ctx, c, "default", recentID)

		liveID, liveSeq := startWorkflow(t, ctx, c, "default", now.Add(-10*24*time.Hour))
		addInstanceRows(t, ctx, c, "default", liveID, liveSeq)
		// no endLook: liveID keeps its loom_loop_due row, despite an
		// equally old last event — age alone never qualifies an instance

		if err := c.sweepRetention(ctx); err != nil {
			t.Fatalf("sweepRetention: %v", err)
		}

		for _, tbl := range []string{"loom_events", "loom_snapshots", "loom_approvals", "loom_agents", "loom_timers", "loom_effects"} {
			var where string
			var args []any
			switch tbl {
			case "loom_timers":
				where = "service=$1 AND key LIKE '%/' || $2 || '/' || $3"
				args = []any{c.reg.Service, "default", oldID.String()}
			case "loom_effects":
				where = "service=$1 AND scope LIKE '%:' || $2"
				args = []any{c.reg.Service, strconv.FormatInt(oldSeq, 10)}
			default:
				where = "service=$1 AND aggregate_type='Workflow' AND namespace='default' AND aggregate_id=$2"
				args = []any{c.reg.Service, oldID}
			}
			if n := countRows(t, ctx, c, tbl, where, args...); n != 0 {
				t.Errorf("ended-before-window instance: %s has %d rows, want 0", tbl, n)
			}
		}

		for name, id := range map[string]uuid.UUID{"ended within window": recentID, "still live": liveID} {
			if n := countRows(t, ctx, c, "loom_events", "service=$1 AND aggregate_type='Workflow' AND namespace='default' AND aggregate_id=$2", c.reg.Service, id); n != 1 {
				t.Errorf("%s instance: loom_events has %d rows, want 1", name, n)
			}
			if n := countRows(t, ctx, c, "loom_snapshots", "service=$1 AND aggregate_type='Workflow' AND namespace='default' AND aggregate_id=$2", c.reg.Service, id); n != 1 {
				t.Errorf("%s instance: loom_snapshots has %d rows, want 1", name, n)
			}
			if n := countRows(t, ctx, c, "loom_approvals", "service=$1 AND aggregate_type='Workflow' AND namespace='default' AND aggregate_id=$2", c.reg.Service, id); n != 1 {
				t.Errorf("%s instance: loom_approvals has %d rows, want 1", name, n)
			}
			if n := countRows(t, ctx, c, "loom_agents", "service=$1 AND aggregate_type='Workflow' AND namespace='default' AND aggregate_id=$2", c.reg.Service, id); n != 1 {
				t.Errorf("%s instance: loom_agents has %d rows, want 1", name, n)
			}
			if n := countRows(t, ctx, c, "loom_timers", "service=$1 AND key LIKE '%/' || 'default' || '/' || $2", c.reg.Service, id.String()); n != 1 {
				t.Errorf("%s instance: loom_timers has %d rows, want 1", name, n)
			}
		}
		if n := countRows(t, ctx, c, "loom_loop_due", "service=$1 AND namespace='default' AND aggregate_id=$2", c.reg.Service, liveID); n != 1 {
			t.Errorf("still-live instance: loom_loop_due has %d rows, want 1", n)
		}

		t.Run("a restart still sees the retained instances", func(t *testing.T) {
			c2 := newRetentionTestClient(t, path, 24*time.Hour)
			if n := countRows(t, ctx, c2, "loom_events", "service=$1", c.reg.Service); n != 2 {
				t.Fatalf("after restart: loom_events has %d rows, want 2 (recent + live)", n)
			}
		})

		t.Run("a projection rebuild still works", func(t *testing.T) {
			// Rebuild's own job (runner.go: "checkpoint to zero and its
			// read model emptied") must still succeed with the removed
			// instance's events gone from the log it will refold on the
			// runner's next pass — that refold is Start's job, exercised
			// by TestAServiceRestartsOnItsSQLiteFile, not Rebuild's.
			if err := c.Rebuild(ctx, "Workflows"); err != nil {
				t.Fatalf("Rebuild: %v", err)
			}
			if n := countRows(t, ctx, c, "loom_entities", "service=$1 AND entity_type='Workflow'", c.reg.Service); n != 0 {
				t.Fatalf("after rebuild: loom_entities has %d rows, want 0 (emptied)", n)
			}
			var seq int64
			if err := c.db.QueryRow(ctx, `SELECT global_seq FROM loom_checkpoints WHERE service=$1 AND runner=$2`,
				c.reg.Service, "projection:Workflows").Scan(&seq); err != nil {
				t.Fatalf("read checkpoint: %v", err)
			}
			if seq != 0 {
				t.Fatalf("after rebuild: checkpoint at %d, want 0", seq)
			}
		})
	})

	t.Run("with no retention set, nothing is removed", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "loom.db")
		c := newRetentionTestClient(t, path, 0)

		id, _ := startWorkflow(t, ctx, c, "default", nowUTC().Add(-365*24*time.Hour))
		endLook(t, ctx, c, "default", id)

		if err := c.sweepRetention(ctx); err != nil {
			t.Fatalf("sweepRetention: %v", err)
		}
		if n := countRows(t, ctx, c, "loom_events", "service=$1 AND aggregate_id=$2", c.reg.Service, id); n != 1 {
			t.Fatalf("Retention=0: loom_events has %d rows, want 1 (untouched)", n)
		}
	})

	t.Run("repeated add-and-remove rounds stop growing the file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "loom.db")
		c := newRetentionTestClient(t, path, time.Hour)

		round := func() {
			for i := 0; i < 15; i++ {
				id, seq := startWorkflow(t, ctx, c, "default", nowUTC().Add(-2*time.Hour))
				addInstanceRows(t, ctx, c, "default", id, seq)
				endLook(t, ctx, c, "default", id)
			}
			if err := c.sweepRetention(ctx); err != nil {
				t.Fatalf("sweepRetention: %v", err)
			}
			if _, err := c.db.Exec(ctx, `PRAGMA wal_checkpoint(TRUNCATE)`); err != nil {
				t.Fatalf("checkpoint: %v", err)
			}
		}

		var sizes []int64
		for i := 0; i < 5; i++ {
			round()
			info, err := os.Stat(path)
			if err != nil {
				t.Fatalf("stat: %v", err)
			}
			sizes = append(sizes, info.Size())
		}

		if n := countRows(t, ctx, c, "loom_events", "service=$1", c.reg.Service); n != 0 {
			t.Fatalf("after the last round's sweep: loom_events has %d rows, want 0", n)
		}

		last, prev := sizes[len(sizes)-1], sizes[len(sizes)-2]
		if last > prev {
			t.Fatalf("file size kept growing: %v (round %d size %d bytes > round %d size %d bytes)", sizes, len(sizes)-1, last, len(sizes)-2, prev)
		}
	})
}
