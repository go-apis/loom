package loom

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestRoadmapTimeBoundaries(t *testing.T) {
	pagingStores(t, func(t *testing.T, c *Client) {
		ctx := t.Context()
		id, other := uuid.New(), uuid.New()
		c.reg.Aggregates[0].NewState = func() AggregateState { return &onlineNoteState{} }
		c.reg.Aggregates[0].SnapshotEvery = 2
		appendNotes(t, c, []uuid.UUID{id}, 1, map[string]any{"email": "first"})
		first := head(t, c)
		appendNotes(t, c, []uuid.UUID{other}, 1, map[string]any{"email": "another"})
		appendNotes(t, c, []uuid.UUID{id}, 1, map[string]any{"email": "second"})
		second := head(t, c)
		appendNotes(t, c, []uuid.UUID{id}, 1, map[string]any{"email": "third"})
		last := head(t, c)
		at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
		pagingExec(t, c.db, "UPDATE loom_events SET at=$1", at)
		pagingExec(t, c.db, "UPDATE loom_events SET at=$1 WHERE global_seq=$2", at.Add(time.Second), last)
		pagingExec(t, c.db, `INSERT INTO loom_snapshots(service,namespace,aggregate_type,aggregate_id,version,state,shape,shape_version) VALUES($1,'default','Note',$2,3,'{"email":"third","count":3}',$3,3)`,
			c.reg.Service, id, snapshotShape(c.reg.Aggregates[0], &onlineNoteState{}))
		// Seed a lagging live view. Neither the earlier nor later inspection
		// may rewind or advance its durable position.
		pagingExec(t, c.db, putPagingDoc, c.reg.Service, "default", id, `{"email":"second","count":2}`)
		if err := saveCheckpoint(ctx, c.db, c.reg.Service, "projection:Notes", second); err != nil {
			t.Fatal(err)
		}

		for _, projection := range []bool{false, true} {
			req := HistoryRequest{Namespace: "default", ID: id, Aggregate: "Note"}
			if projection {
				req.Aggregate, req.Projection = "", "Notes"
			}
			for _, tc := range []struct {
				at    time.Time
				seq   int64
				count int
				email string
			}{
				{time.Time{}, 0, 0, ""}, {at, first - 1, 0, ""}, {at, first, 1, "first"}, {at, second, 2, "second"},
				{at, last, 2, "second"}, {at.Add(time.Nanosecond), 0, 2, "second"}, {time.Time{}, last, 3, "third"},
			} {
				req.At, req.Sequence = tc.at, tc.seq
				result, err := c.InspectHistory(ctx, req)
				if tc.count == 0 {
					if !errors.Is(err, ErrNoRows) {
						t.Fatal(req, err)
					}
					continue
				}
				var state onlineNoteState
				if err != nil || json.Unmarshal(result.State, &state) != nil || state.Count != tc.count || state.Email != tc.email {
					t.Fatal(req, result, state, err)
				}
			}
			req.Namespace = "other"
			if _, err := c.InspectHistory(ctx, req); !errors.Is(err, ErrNoRows) {
				t.Fatal(err)
			}
		}
		if n, email := noteCount(t, c, id); n != 2 || email != "second" || projCheckpoint(t, c) != second {
			t.Fatal("inspection changed live state")
		}
		pagingExec(t, c.db, "UPDATE loom_events SET at=$1 WHERE global_seq=$2", at.Add(-time.Second), last)
		req := HistoryRequest{Namespace: "default", ID: id, Aggregate: "Note", At: at, Sequence: first}
		if _, err := c.InspectHistory(ctx, req); err == nil {
			t.Fatal("accepted non-prefix timestamp cut")
		}
		req.At, req.Sequence = time.Time{}, last
		pagingExec(t, c.db, "UPDATE loom_events SET version=4 WHERE global_seq=$1", last)
		if _, err := c.InspectHistory(ctx, req); err == nil {
			t.Fatal("accepted incomplete aggregate history")
		}
		req.Aggregate, req.Projection = "", "Notes"
		if _, err := c.InspectHistory(ctx, req); err == nil {
			t.Fatal("accepted missing projection input")
		}
	})
}

func TestRoadmapTimeRemoteShred(t *testing.T) {
	onlineRebuildStores(t, func(t *testing.T, c *Client, _ bool) {
		ctx := t.Context()
		id := uuid.New()
		blocks := new(testBlocks)
		c.archiveStore = blocks
		c.archiveOffload = true
		c.archiveCache.init(0, 0)
		a := c.reg.Aggregates[0]
		a.NewState = func() AggregateState { return &onlineNoteState{} }
		a.StatePII = []string{"email"}
		a.StateSecret = []string{"email"}
		a.ArchiveDays = 1
		appendNotes(t, c, []uuid.UUID{id}, 1, map[string]any{"email": "private-value"})
		first := head(t, c)
		appendNotes(t, c, []uuid.UUID{id}, 1, map[string]any{"email": "new-value"})
		pagingExec(t, c.db, "UPDATE loom_events SET at=$1", nowUTC().Add(-48*time.Hour))
		if n, err := c.ArchiveEvents(ctx, "Note"); err != nil || n != 2 || len(blocks.objects) == 0 {
			t.Fatal(n, err)
		}
		req := HistoryRequest{Aggregate: "Note", Namespace: "default", ID: id, Sequence: first}
		check := func(want string) {
			t.Helper()
			res, err := c.InspectHistory(ctx, req)
			if err != nil || res.Version != 1 || res.Sequence != first || string(res.State) != want {
				t.Fatal(string(res.State), err)
			}
		}
		check(`{"count":1,"email":"secret:sha256:1b4a2c45"}`)
		req.Aggregate, req.Projection = "", "Notes"
		res, err := c.InspectHistory(ctx, req)
		if err != nil || string(res.State) != `{"count":1}` {
			t.Fatal(string(res.State), err)
		}
		req.Aggregate, req.Projection = "Note", ""
		if err := c.Shred(ctx, "default", id); err != nil {
			t.Fatal(err)
		}
		check(`{"count":1,"email":"secret:sha256:12ae32cb"}`)
		blocks.corrupt = true
		if res, err := c.InspectHistory(ctx, req); err == nil || res.State != nil {
			t.Fatal("accepted corrupt archive", err)
		}
		c.archiveStore = nil
		req.Sequence = first - 1
		if _, err := c.InspectHistory(ctx, req); !errors.Is(err, ErrNoRows) {
			t.Fatal("read a remote event beyond the cut", err)
		}
		req.Sequence = first
		if _, err := c.InspectHistory(ctx, req); err == nil {
			t.Fatal("accepted unavailable remote history")
		}
	})
}

func TestRoadmapTimeKeyedProjection(t *testing.T) {
	pagingStores(t, func(t *testing.T, c *Client) {
		ctx := t.Context()
		row, other := uuid.New(), uuid.New()
		c.reg.Projections[0].EntityID = func(e *Event) uuid.UUID {
			id, _ := uuid.Parse(e.Data.(*onlineNote).Email)
			return id
		}
		appendNotes(t, c, []uuid.UUID{uuid.New(), uuid.New()}, 1, map[string]any{"email": row.String()})
		appendNotes(t, c, []uuid.UUID{uuid.New()}, 1, map[string]any{"email": other.String()})
		last := head(t, c)
		// A coincident source stream, namespace and entity key under another
		// service must affect neither the timestamp cut nor the row fold.
		pagingExec(t, c.db, `INSERT INTO loom_events(service,namespace,aggregate_type,aggregate_id,version,type,schema_version,at,data)
			SELECT 'elsewhere',namespace,aggregate_type,aggregate_id,version,type,schema_version,at,data FROM loom_events WHERE service=$1`, c.reg.Service)
		pagingExec(t, c.db, `INSERT INTO loom_events(service,namespace,aggregate_type,aggregate_id,version,type,schema_version,at,data)
			SELECT service,'elsewhere',aggregate_type,aggregate_id,version,type,schema_version,at,data FROM loom_events WHERE service=$1`, c.reg.Service)
		req := HistoryRequest{Projection: "Notes", Namespace: "default", ID: row, Sequence: last + 100}
		res, err := c.InspectHistory(ctx, req)
		var state onlineNoteState
		if err != nil || json.Unmarshal(res.State, &state) != nil || state.Count != 2 || state.Email != row.String() || res.Sequence >= last || res.Version != 0 {
			t.Fatal(string(res.State), err)
		}
	})
}

func TestRoadmapTimeRejectedRequests(t *testing.T) {
	reg := onlineRebuildRegistry(false)
	c := &Client{reg: reg} // unsupported declarations must fail before a database read
	id := uuid.New()
	for _, r := range []HistoryRequest{
		{ID: id, Aggregate: "Note"}, {Namespace: "north", Aggregate: "Note"},
		{Namespace: "north", ID: id}, {Namespace: "north", ID: id, Aggregate: "Note", Projection: "Notes"},
		{Namespace: "north", ID: id, Aggregate: "Note", Sequence: -1},
		{Namespace: "north", ID: id, Aggregate: "missing"}, {Namespace: "north", ID: id, Projection: "missing"},
	} {
		if _, err := c.InspectHistory(t.Context(), r); err == nil {
			t.Fatal(r)
		}
	}
	for _, mutate := range []func(*Registry){
		func(r *Registry) {
			r.Projections[0].Fold = func(EntityState, *Event) error { panic("custom fold invoked") }
		},
		func(r *Registry) { r.Events[0].Service = "remote" },
		func(r *Registry) { r.Projections[0].EntityReadAllow = []Rule{{}} },
		func(r *Registry) {
			r.Projections = append(r.Projections, &ProjectionDef{Name: "More", Entity: "NoteView"})
		},
	} {
		reg := onlineRebuildRegistry(false)
		mutate(reg)
		if _, err := (&Client{reg: reg}).InspectHistory(t.Context(), HistoryRequest{Namespace: "north", ID: id, Projection: "Notes"}); err == nil {
			t.Fatal("unsupported projection accepted")
		}
	}
}

// A full batch with no event routed to the requested ID must still advance.
func TestRoadmapTimeMultipleBatches(t *testing.T) {
	pagingStores(t, func(t *testing.T, c *Client) {
		ctx := t.Context()
		id, other := uuid.New(), uuid.New()
		tx, err := c.db.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(ctx)
		var events []*Event
		for i := 1; i <= replayBatch+1; i++ {
			stream, version := other, i
			if i > replayBatch {
				stream, version = id, 1
			}
			events = append(events, &Event{Service: c.reg.Service, Namespace: "north", AggregateType: "Note", AggregateID: stream,
				Version: version, At: nowUTC(), Type: "Noted", SchemaVersion: 1, Data: &onlineNote{Email: "last"}})
		}
		if err := c.appendEvents(ctx, tx, events); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		end := events[len(events)-1].GlobalSeq
		req := HistoryRequest{Namespace: "north", Projection: "Notes", ID: id, Sequence: end}
		res, err := c.InspectHistory(ctx, req)
		if err != nil || res.Sequence != end || string(res.State) != `{"email":"last","count":1}` {
			t.Fatal(string(res.State), err)
		}
	})
}

func TestRoadmapTimeLegacyEvents(t *testing.T) {
	pagingStores(t, func(t *testing.T, c *Client) {
		ctx := t.Context()
		id := uuid.New()
		c.reg.Aggregates[0].NewState = func() AggregateState { return &onlineNoteState{} }
		event := c.reg.Events[0]
		event.SchemaVersion = 2
		event.Upcasts = map[int]UpcastFunc{1: func(data []byte) ([]byte, error) {
			var old struct {
				Address string `json:"address"`
			}
			if err := json.Unmarshal(data, &old); err != nil {
				return nil, err
			}
			return json.Marshal(onlineNote{Email: old.Address})
		}}
		appendNotes(t, c, []uuid.UUID{id}, 1, map[string]any{"address": "legacy"})
		first := head(t, c)
		appendNotes(t, c, []uuid.UUID{id}, 1, map[string]any{"email": "current"})
		last := head(t, c)
		pagingExec(t, c.db, "UPDATE loom_events SET schema_version=2 WHERE global_seq=$1", last)
		for _, req := range []HistoryRequest{{Aggregate: "Note", ID: id, Namespace: "default"}, {Projection: "Notes", ID: id, Namespace: "default"}} {
			for _, tc := range []struct {
				seq  int64
				want string
			}{{first, `{"email":"legacy","count":1}`}, {last, `{"email":"current","count":2}`}} {
				req.Sequence = tc.seq
				got, err := c.InspectHistory(ctx, req)
				if err != nil || got.Sequence != tc.seq || string(got.State) != tc.want {
					t.Fatal(req, string(got.State), err)
				}
			}
		}
		pagingExec(t, c.db, "UPDATE loom_events SET schema_version=3 WHERE global_seq=$1", last)
		got, err := c.InspectHistory(ctx, HistoryRequest{Aggregate: "Note", ID: id, Namespace: "default", Sequence: last})
		var upcast *UpcastError
		if !errors.As(err, &upcast) || got.State != nil {
			t.Fatal("unreadable input returned partial state", got, err)
		}
	})
}
