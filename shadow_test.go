package loom

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestRoadmapShadowRows(t *testing.T) {
	onlineRebuildStores(t, func(t *testing.T, c *Client, _ bool) {
		ctx := t.Context()
		ids := []uuid.UUID{uuid.New(), uuid.New(), uuid.New(), uuid.New(), uuid.New()}
		const private = "private@example.invalid"
		for _, id := range ids {
			appendNotes(t, c, []uuid.UUID{id}, 2, map[string]any{"email": private})
		}
		if err := c.RebuildOnline(ctx, "Notes", nil); err != nil {
			t.Fatal(err)
		}
		cut := head(t, c)
		appendNotes(t, c, ids, 1, map[string]any{"email": "after cut"})
		// A stale live row and a missing one exercise both sides of the union.
		pagingExec(t, c.db, "DELETE FROM loom_entities WHERE service=$1 AND id=$2", c.reg.Service, ids[4])
		pagingExec(t, c.db, putPagingDoc, c.reg.Service, "default", uuid.New(), `{"count":17}`)
		p := c.reg.Projections[0]
		p.ShadowFold = func(s EntityState, e *Event) error {
			if e.Data.(*onlineNote).Email != private {
				return errors.New("unexpected payload")
			}
			switch e.AggregateID {
			case ids[1]:
				s.(*onlineNoteState).Count++
			case ids[2]:
				return errors.New(private)
			case ids[3]:
				panic(private)
			}
			return s.Fold(e.Type, e.Data)
		}
		o := ShadowOptions{Namespace: "default", Projection: "Notes", SampleLimit: 2, MaxEvents: 10}
		r, err := c.EvaluateShadow(ctx, o)
		if err != nil || r.Checkpoint != cut || r.Head != head(t, c) || r.Lag != 5 || r.Events != 10 || r.Matched != 1 || r.Changed != 1 || r.Failed != 2 || r.CandidateOnly != 1 || r.LiveOnly != 1 || len(r.Samples) != 2 || r.Samples[0].Kind != "changed" || r.Samples[1].Kind != "failed" || r.Samples[0].First >= r.Samples[1].First {
			t.Fatal(r, err)
		}
		data, _ := json.Marshal(r)
		for _, v := range []string{private, "default", ids[0].String(), "email"} {
			if bytes.Contains(data, []byte(v)) {
				t.Fatal("private output")
			}
		}
		if n, email := noteCount(t, c, ids[1]); n != 2 || email != private || projCheckpoint(t, c) != cut || shadowRows(t, c) != 0 {
			t.Fatal("evaluation mutated storage")
		}
		o.MaxEvents--
		if r, err = c.EvaluateShadow(ctx, o); err == nil || r.Events != 0 || r.Samples != nil {
			t.Fatal(r, err)
		}
		o.Namespace = "elsewhere"
		if r, err = c.EvaluateShadow(ctx, o); err != nil || r.Events+r.Matched != 0 || r.LiveOnly != 0 {
			t.Fatal(r, err)
		}
	})
}

func TestRoadmapShadowConcurrentCheckpoint(t *testing.T) {
	pagingStores(t, func(t *testing.T, c *Client) {
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		id, source := uuid.New(), uuid.New()
		p := c.reg.Projections[0]
		p.EntityID = func(*Event) uuid.UUID { return id }
		appendNotes(t, c, []uuid.UUID{id, source}, 1, map[string]any{"email": "initial"})
		if err := c.RebuildOnline(ctx, "Notes", nil); err != nil {
			t.Fatal(err)
		}
		cut := head(t, c)
		started, resume := make(chan struct{}), make(chan struct{})
		p.ShadowFold = func(s EntityState, e *Event) error {
			if e.AggregateID == id {
				close(started)
				select {
				case <-resume:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return s.Fold(e.Type, e.Data)
		}
		type result struct {
			r   ShadowReport
			err error
		}
		done := make(chan result, 1)
		go func() {
			r, err := c.EvaluateShadow(ctx, ShadowOptions{Namespace: "default", Projection: "Notes"})
			done <- result{r, err}
		}()
		select {
		case <-started:
		case res := <-done:
			t.Fatal("did not reach candidate", res)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		appendNotes(t, c, []uuid.UUID{source}, 1, map[string]any{"email": "new"})
		if err := c.RebuildOnline(ctx, "Notes", nil); err != nil {
			t.Fatal(err)
		}
		close(resume)
		res := <-done
		if res.err != nil || res.r.Matched != 1 || res.r.Events != 2 || res.r.Head != cut || res.r.Checkpoint != cut || projCheckpoint(t, c) <= cut {
			t.Fatal(res)
		}
		if n, email := noteCount(t, c, id); n != 3 || email != "new" {
			t.Fatal(n, email)
		}
	})
}

func TestRoadmapShadowRejected(t *testing.T) {
	for _, mutate := range []func(*Registry){
		func(r *Registry) { r.Projections[0].ShadowFold = nil },
		func(r *Registry) { r.Projections[0].EntityID = nil },
		func(r *Registry) { r.Projections[0].EntityReadRoles = []string{"admin"} },
		func(r *Registry) { r.Projections = append(r.Projections, &ProjectionDef{Entity: "NoteView"}) },
		func(r *Registry) { r.Events[0].Service = "remote" },
	} {
		r := onlineRebuildRegistry(false)
		r.Projections[0].ShadowFold = func(EntityState, *Event) error { panic("called") }
		mutate(r)
		if _, err := (&Client{reg: r}).EvaluateShadow(t.Context(), ShadowOptions{Namespace: "default", Projection: "Notes"}); err == nil || errors.Is(err, errShadowRead) {
			t.Fatal("missing eligibility check", err)
		}
	}
}

func TestRoadmapShadowIncompleteHistory(t *testing.T) {
	pagingStores(t, func(t *testing.T, c *Client) {
		id := uuid.New()
		appendNotes(t, c, []uuid.UUID{id}, 2, map[string]any{})
		if err := c.RebuildOnline(t.Context(), "Notes", nil); err != nil {
			t.Fatal(err)
		}
		pagingExec(t, c.db, "DELETE FROM loom_events WHERE version=1 AND service=$1", c.reg.Service)
		c.reg.Projections[0].ShadowFold = func(s EntityState, e *Event) error { return s.Fold(e.Type, e.Data) }
		if r, err := c.EvaluateShadow(t.Context(), ShadowOptions{Namespace: "default", Projection: "Notes"}); err == nil || r.Samples != nil {
			t.Fatal(r, err)
		}
	})
}

func TestRoadmapShadowBatchBoundary(t *testing.T) {
	pagingStores(t, func(t *testing.T, c *Client) {
		ctx := t.Context()
		id := uuid.New()
		tx, err := c.db.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(ctx)
		var events []*Event
		for i := 1; i <= replayBatch+1; i++ {
			events = append(events, &Event{Service: c.reg.Service, Namespace: "default", AggregateType: "Note", AggregateID: id, Version: i, At: nowUTC(), Type: "Noted", SchemaVersion: 1, Data: &onlineNote{}})
		}
		if err := c.appendEvents(ctx, tx, events); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		p := c.reg.Projections[0]
		p.ShadowFold = func(s EntityState, e *Event) error { return s.Fold(e.Type, e.Data) }
		o := ShadowOptions{Namespace: "default", Projection: p.Name, MaxEvents: len(events)}
		r, err := c.EvaluateShadow(ctx, o)
		if err != nil || r.Events != 0 || r.Checkpoint != 0 || r.Head == 0 || r.Lag != r.Head {
			t.Fatal(r, err)
		}
		if err := c.RebuildOnline(ctx, p.Name, nil); err != nil {
			t.Fatal(err)
		}
		r, err = c.EvaluateShadow(ctx, o)
		if err != nil || r.Events != len(events) || r.Matched != 1 || r.Changed != 0 || r.Lag != 0 {
			t.Fatal(r, err)
		}
	})
}
