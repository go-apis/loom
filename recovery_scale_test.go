package loom

import (
	"fmt"
	"testing"
)

// Use the next real stream version but a deliberately different payload. A
// successful later append of this same version must not expose the sentinel.
func stagePendingAppend(t *testing.T, db scaleDB, p scalePlan) Tx {
	t.Helper()
	ctx := t.Context()
	c := db.open(t, 2)
	tx, err := c.db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback(ctx) })
	e := &Event{Service: "scale", Namespace: "local", AggregateType: "Stream", AggregateID: scaleID(0),
		Version: p.count(0) + 1, Type: "Changed", SchemaVersion: 2, At: nowUTC(), Data: map[string]string{"value": "uncommitted"}}
	if err := c.appendEvents(ctx, tx, []*Event{e}); err != nil {
		t.Fatal(err)
	}
	const check = `SELECT EXISTS (SELECT FROM loom_events WHERE global_seq=$1 AND data->>'value'='uncommitted')`
	var visible bool
	if err := tx.QueryRow(ctx, check, e.GlobalSeq).Scan(&visible); err != nil || !visible {
		t.Fatalf("pending append not visible inside transaction: %v", err)
	}
	if err := db.pool.QueryRow(ctx, check, e.GlobalSeq).Scan(&visible); err != nil || visible {
		t.Fatalf("unexpected visibility outside transaction: %v", err)
	}
	return tx
}

func holdPendingAppend(t *testing.T, db scaleDB, p scalePlan) {
	tx := stagePendingAppend(t, db, p)
	// The orchestrator must observe this statement and an assigned XID on
	// this backend before stopping the disposable server. Never commit here.
	if _, err := tx.Exec(t.Context(), `SELECT pg_sleep(600) /* loom_pending */`); err == nil || !tx.Closed() {
		t.Fatalf("expected a broken transaction after database interruption, got %v", err)
	}
	t.Log("lost connection with a verified uncommitted append")
}

func continueRestored(t *testing.T, db scaleDB, p scalePlan) {
	ctx := t.Context()
	c := db.open(t, 2)
	defer c.close()
	var cursor int64
	if err := db.pool.QueryRow(ctx, `SELECT max(global_seq) FROM loom_events WHERE service='scale'`).Scan(&cursor); err != nil {
		t.Fatal(err)
	}
	next := p.count(0) + 1
	if err := scaleAppend(ctx, c.Client, 0, next, next); err != nil {
		t.Fatal(err)
	}
	rows, err := c.QueryLog(ctx, LogQuery{AfterSeq: cursor, Ascending: true, Limit: 2})
	if err != nil || len(rows) != 1 || rows[0].AggregateID != scaleID(0).String() || rows[0].Version != next || rows[0].GlobalSeq <= cursor || rows[0].SchemaVersion != 2 {
		t.Fatalf("unexpected continuation after %d: %+v %v", cursor, rows, err)
	}
	state, version, err := c.Load(ctx, "Stream", "local", scaleID(0))
	if err != nil || version != next || state.(*scaleState).count != next || state.(*scaleState).last != fmt.Sprintf("0/%d", next) {
		t.Fatalf("continuation fold at version %d: %+v %v", version, state, err)
	}
	t.Logf("continued at version %d, sequence %d after %d", next, rows[0].GlobalSeq, cursor)
}

// Ordinary integration coverage exercises both sides of the visibility
// boundary. The separate Docker drill actually crashes and restarts the server.
func TestRoadmapRestart(t *testing.T) {
	db := newScaleDB(t, true)
	p := scalePlan{events: 53, clients: 7, replicas: 4, batch: 3}
	prepareReplicas(t, db)
	writeReplicas(t, db, p, 0, p.replicas)
	archiveReplicas(t, db, p)
	tx := stagePendingAppend(t, db, p)
	if err := tx.Rollback(t.Context()); err != nil {
		t.Fatal(err)
	}
	verifyReplicas(t, db, p)
	continueRestored(t, db, p)
}
