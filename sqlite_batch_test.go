package loom

import (
	"context"
	"fmt"
	"github.com/google/uuid"
	"testing"
)

type batchSummary struct {
	Name  string `json:"name"`
	Count int    `json:"count"`
}

func (s *batchSummary) Fold(_ string, v any) error {
	s.Name = v.(*batchSummary).Name
	s.Count++
	return nil
}
func summaryProjection() *ProjectionDef {
	return &ProjectionDef{Name: "summaries", Entity: "Summary", Events: []string{"Changed"}, EntityID: func(e *Event) uuid.UUID { return e.AggregateID }, NewState: func() EntityState { return &batchSummary{} }}
}

func TestSQLiteBatchedEntities(t *testing.T) {
	c := sqliteQueryClient(t)
	ctx := t.Context()
	c.reg.Projections[0] = summaryProjection()
	ids := make([]uuid.UUID, 1201)
	for i := range ids {
		ids[i] = uuid.New()
	}
	for _, i := range []int{0, 1000, 1200} {
		for _, ns := range []string{"ns", "other"} {
			if _, err := c.db.Exec(ctx, `INSERT INTO loom_entities(service,namespace,entity_type,id,data) VALUES($1,$2,'Summary',$3,$4)`, c.reg.Service, ns, ids[i], fmt.Sprintf(`{"name":%q}`, ns)); err != nil {
				t.Fatal(err)
			}
		}
	}
	got, err := c.Entities(ctx, "Summary", "ns", append(ids, ids[0]))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 {
		t.Fatal(len(got))
	}
	for id, s := range got {
		single, err := c.Entity(ctx, "Summary", "ns", id)
		if err != nil || single.(*batchSummary).Name != "ns" || *s.(*batchSummary) != *single.(*batchSummary) {
			t.Fatalf("%v: %v vs %v: %v", id, s, single, err)
		}
	}
}
func TestSQLiteDocumentBatchFold(t *testing.T) {
	c := sqliteQueryClient(t)
	p := summaryProjection()
	c.reg.Projections[0] = p
	ctx := t.Context()
	id := uuid.New()
	for i := 1; i <= 2; i++ {
		tx, err := c.db.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(context.Background())
		var evts []*Event
		for _, ns := range []string{"one", "two", "one"} {
			evts = append(evts, &Event{Namespace: ns, AggregateID: id, Type: "Changed", Data: &batchSummary{Name: ns}})
		}
		if _, err := c.foldEvents(ctx, tx, p, evts); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		for ns, n := range map[string]int{"one": 2 * i, "two": i} {
			s, err := c.Entity(ctx, p.Entity, ns, id)
			if err != nil || s == nil || *s.(*batchSummary) != (batchSummary{ns, n}) {
				t.Fatalf("%s: %v %v", ns, s, err)
			}
		}
	}
}

func TestSQLiteListIndexes(t *testing.T) {
	c := sqliteQueryClient(t)
	ctx := t.Context()
	for _, want := range []int{0, 2, 2} {
		if err := c.Migrate(ctx); err != nil {
			t.Fatal(err)
		}
		var n int
		if err := c.db.QueryRow(ctx, `SELECT count(*) FROM sqlite_master WHERE type='index' AND name IN ('loom_entities_newest','loom_records_newest')`).Scan(&n); err != nil || n != want {
			t.Fatalf("indexes=%d want %d: %v", n, want, err)
		}
		c.sqliteListIndexes = true
	}
}
