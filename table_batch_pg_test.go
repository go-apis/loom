package loom

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

// These tests need a Postgres (see checkpoint_pg_test.go) and skip
// without one. They live in package loom, like checkpoint_pg_test.go, to
// drive a projection's step directly and count the statements it sends.

// tbatchPayload and tbatchState are the backlog's single event type and
// read-model state: one int field, folded by assignment.
type tbatchPayload struct {
	N int `json:"n"`
}

type tbatchState struct {
	N int `json:"n"`
}

func (s *tbatchState) Fold(_ string, data any) error {
	s.N = data.(*tbatchPayload).N
	return nil
}

// tbatchRegistry is one event folded by two projections of the same
// shape over the same backlog: DocBatch into the doc store, TblBatch into
// a @table, so a batch's statement total can be compared between the two
// read-model kinds under otherwise identical load.
func tbatchRegistry() *Registry {
	return &Registry{
		Service: "tbatch",
		Events: []*EventDef{
			{Name: "Bumped", SchemaVersion: 1, New: func() any { return &tbatchPayload{} }},
		},
		Projections: []*ProjectionDef{
			{
				Name:     "DocBatch",
				Events:   []string{"Bumped"},
				Entity:   "DocThing",
				NewState: func() EntityState { return &tbatchState{} },
				EntityID: func(evt *Event) uuid.UUID { return evt.AggregateID },
			},
			{
				Name:     "TblBatch",
				Events:   []string{"Bumped"},
				Entity:   "TblThing",
				NewState: func() EntityState { return &tbatchState{} },
				EntityID: func(evt *Event) uuid.UUID { return evt.AggregateID },
			},
		},
		Tables: []*TableDef{
			{
				Entity: "TblThing",
				Name:   "loom_t_tbatch_tblthing",
				DDL: `CREATE TABLE IF NOT EXISTS loom_t_tbatch_tblthing (
	service    text NOT NULL,
	namespace  text NOT NULL,
	id         uuid NOT NULL,
	"n" bigint,
	updated_at timestamptz NOT NULL DEFAULT now(),
	PRIMARY KEY (service, namespace, id)
);`,
				Columns: []TableColumn{{Name: "n", Type: "bigint"}},
				Values: func(state EntityState) []any {
					return []any{int64(state.(*tbatchState).N)}
				},
			},
		},
	}
}

// appendBumped appends n Bumped events to the log, each its own aggregate
// (distinct id, version 1): a backlog of n rows to fold, not n events
// folded into one.
func appendBumped(t *testing.T, ctx context.Context, pool *pgxpool.Pool, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		data, _ := json.Marshal(tbatchPayload{N: i})
		if _, err := pool.Exec(ctx, `
			INSERT INTO loom_events (service, namespace, aggregate_type, aggregate_id, version, type, schema_version, at, data)
			VALUES ('tbatch', 'default', 'Thing', $1, 1, 'Bumped', 1, now(), $2)`,
			uuid.New(), data); err != nil {
			t.Fatal(err)
		}
	}
}

// TestTableBatchCatchUpSendsFarFewerStatementsThanPerEvent is the goal's
// benchmark acceptance check: a 2,000-event backlog, folded in batches of
// logBatch (200), sends a @table catch-up about as many statements as the
// doc-store catch-up of the same shape — not the ~one-batch-read-plus-write
// turning into a statement per event that a per-event @table path would
// send. Both totals, and their ratio, are logged either way.
func TestTableBatchCatchUpSendsFarFewerStatementsThanPerEvent(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	counter := &statementCounter{}
	pool := checkpointPG(t, counter)
	reg := tbatchRegistry()
	cli, err := New(Config{DB: pool, Registry: reg})
	if err != nil {
		t.Fatal(err)
	}
	if err := cli.Migrate(ctx); err != nil {
		t.Fatal(err)
	}

	const n = 2000
	appendBumped(t, ctx, pool, n)
	head, err := cli.maxLogSeq(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// no Start: steps are driven by hand, and the fan-out holds nothing,
	// so every step reads its batch straight from the log, as a fresh
	// runner catching up on a backlog would.
	cli.fan.setHead(head)
	cli.leader.Store(true)

	catchUp := func(p *ProjectionDef) int {
		pos := cli.track(newRunnerPos("projection:"+p.Name, nil))
		step := cli.projectionStep(p, pos)
		counter.take() // drop Migrate's and appendBumped's statements, once
		total := 0
		for i := 0; ; i++ {
			if i > n/logBatch+5 {
				t.Fatalf("%s: never caught up", p.Name)
			}
			got, err := step(ctx)
			if err != nil {
				t.Fatal(err)
			}
			total += len(counter.take())
			if got == 0 {
				break
			}
		}
		return total
	}

	docTotal := catchUp(reg.Projections[0]) // DocBatch: doc store
	tblTotal := catchUp(reg.Projections[1]) // TblBatch: @table

	var docRows, tblRows int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM loom_entities WHERE service='tbatch' AND entity_type='DocThing'`).Scan(&docRows); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM loom_t_tbatch_tblthing WHERE service='tbatch'`).Scan(&tblRows); err != nil {
		t.Fatal(err)
	}
	if docRows != n || tblRows != n {
		t.Fatalf("folded %d doc rows and %d table rows, want %d of each", docRows, tblRows, n)
	}

	ratio := float64(tblTotal) / float64(docTotal)
	t.Logf("%d events in batches of %d: doc-store %d statements, @table %d statements (%.2fx doc-store)",
		n, logBatch, docTotal, tblTotal, ratio)

	if tblTotal > 2*docTotal {
		t.Fatalf("@table catch-up sent %d statements, more than 2x the doc-store's %d", tblTotal, docTotal)
	}
	if docTotal >= 4*n || tblTotal >= 4*n {
		t.Fatalf("doc-store sent %d and @table sent %d statements for %d events, want both well under %d (a per-event @table path sends about that many)",
			docTotal, tblTotal, n, 4*n)
	}
}
