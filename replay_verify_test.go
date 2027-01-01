package loom

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
)

func replayNote(c *Client) ReplaySampleOptions {
	a := c.reg.Aggregates[0]
	a.VerifyReplay = true
	a.NewState = func() AggregateState { return &onlineNoteState{} }
	return ReplaySampleOptions{Namespace: "default", Aggregate: "Note"}
}

func oneReplay(t *testing.T, c *Client, o ReplaySampleOptions, want ReplayStatus) ReplayObservation {
	t.Helper()
	p, err := c.VerifyReplaySample(t.Context(), o)
	if err != nil || len(p.Streams) != 1 || p.Streams[0].Status != want {
		t.Fatalf("want %s, got %+v (%v)", want, p, err)
	}
	return p.Streams[0]
}

func TestRoadmapReplaySnapshots(t *testing.T) {
	pagingStores(t, func(t *testing.T, c *Client) {
		o := replayNote(c)
		id := uuid.New()
		appendNotes(t, c, []uuid.UUID{id}, 2, map[string]any{"email": "first"})
		a := c.reg.Aggregates[0]
		a.SnapshotEvery = 2
		pagingExec(t, c.db, `INSERT INTO loom_snapshots(service,namespace,aggregate_type,aggregate_id,version,state,shape,shape_version) VALUES($1,'default','Note',$2,2,'{"email":"first","count":2}',$3,2)`, c.reg.Service, id, snapshotShape(a, a.NewState()))
		appendNotes(t, c, []uuid.UUID{id}, 1, map[string]any{"email": "last"})
		o.MaxEvents = 3
		ob := oneReplay(t, c, o, ReplayVerified)
		if ob.Head != head(t, c) || ob.SnapshotVersion != 2 {
			t.Fatal(ob)
		}
		o.MaxEvents = 2
		oneReplay(t, c, o, ReplayOverBudget)
		o.MaxEvents = 0
		pagingExec(t, c.db, `UPDATE loom_snapshots SET state='{"email":"wrong","count":2}'`)
		oneReplay(t, c, o, ReplayDrift) // a later assignment hides the drift at head
		oneReplay(t, c, o, ReplayDrift) // verification left the snapshot alone
		pagingExec(t, c.db, `UPDATE loom_snapshots SET version=4`)
		oneReplay(t, c, o, ReplayOnly) // no load takes a snapshot whose shape is of another version
		pagingExec(t, c.db, `UPDATE loom_snapshots SET shape_version=4`)
		oneReplay(t, c, o, ReplayIncomplete)
		a.SnapshotEvery = 0
		oneReplay(t, c, o, ReplayOnly)
		pagingExec(t, c.db, `UPDATE loom_events SET version=5 WHERE global_seq=$1`, ob.Head)
		oneReplay(t, c, o, ReplayIncomplete)
	})
}

type replayTestFold struct {
	Value int
	step  func() int
}

func (s *replayTestFold) Fold(string, any) error { s.Value = s.step(); return nil }

func TestRoadmapReplayNondeterminism(t *testing.T) {
	pagingStores(t, func(t *testing.T, c *Client) {
		o := replayNote(c)
		i := 0
		c.reg.Aggregates[0].NewState = func() AggregateState { return &replayTestFold{step: func() int { i++; return i }} }
		appendNotes(t, c, []uuid.UUID{uuid.New()}, 1, nil)
		oneReplay(t, c, o, ReplayNondeterministic)
	})
}

func TestRoadmapReplayConcurrentAppend(t *testing.T) {
	pagingStores(t, func(t *testing.T, c *Client) {
		o := replayNote(c)
		id := uuid.New()
		appendNotes(t, c, []uuid.UUID{id}, 1, nil)
		started, release := make(chan struct{}), make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		defer unblock()
		pause := sync.OnceFunc(func() { close(started); <-release })
		c.reg.Aggregates[0].NewState = func() AggregateState { return &replayTestFold{step: func() int { pause(); return 1 }} }
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		type result struct {
			page ReplaySample
			err  error
		}
		done := make(chan result, 1)
		go func() { p, err := c.VerifyReplaySample(ctx, o); done <- result{p, err} }()
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		appendNotes(t, c, []uuid.UUID{id}, 1, nil)
		unblock()
		got := <-done
		if got.err != nil || len(got.page.Streams) != 1 || got.page.Streams[0].Status != ReplayChangedHead || got.page.Streams[0].Head >= head(t, c) {
			t.Fatal(got)
		}
		oneReplay(t, c, o, ReplayOnly)
	})
}

func TestRoadmapReplayRemotePrivacy(t *testing.T) {
	onlineRebuildStores(t, func(t *testing.T, c *Client, _ bool) {
		ctx := t.Context()
		o := replayNote(c)
		a := c.reg.Aggregates[0]
		a.StatePII = []string{"email"}
		a.StateSecret = a.StatePII
		a.ArchiveDays, a.SnapshotEvery = 1, 1
		id := uuid.New()
		blocks := new(testBlocks)
		c.archiveStore, c.archiveOffload = blocks, true
		appendNotes(t, c, []uuid.UUID{id}, 1, map[string]any{"email": "secret-event-value"})
		tx, err := c.db.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(ctx)
		data, err := c.sealSnapshot(ctx, tx, a, o.Namespace, id, &onlineNoteState{Email: "secret-snapshot-value", Count: 1})
		if err != nil {
			t.Fatal(err)
		}
		if err = c.writeSnapshot(ctx, tx, a, o.Namespace, id, data, 1, snapshotShape(a, a.NewState())); err != nil {
			t.Fatal(err)
		}
		if err = tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		pagingExec(t, c.db, "UPDATE loom_events SET at=$1", nowUTC().Add(-48*time.Hour))
		if n, err := c.ArchiveEvents(ctx, "Note"); err != nil || n != 1 || len(blocks.objects) == 0 {
			t.Fatal(n, err)
		}
		ob := oneReplay(t, c, o, ReplayDrift)
		raw, err := json.Marshal(ob)
		if err != nil || bytes.Contains(raw, []byte("secret")) || bytes.Contains(raw, []byte(id.String())) {
			t.Fatal("private report")
		}
		if err = c.Shred(ctx, o.Namespace, id); err != nil {
			t.Fatal(err)
		}
		oneReplay(t, c, o, ReplayVerified) // both encrypted fields now decode to zero
		blocks.corrupt = true
		oneReplay(t, c, o, ReplayUnavailable)
		c.archiveStore = nil
		oneReplay(t, c, o, ReplayUnavailable)
	})
}

func TestRoadmapReplaySampling(t *testing.T) {
	pagingStores(t, func(t *testing.T, c *Client) {
		o := replayNote(c)
		ids := []uuid.UUID{uuid.New(), uuid.New()}
		appendNotes(t, c, ids, 2, nil)
		end := head(t, c)
		o.Limit = 1
		p, err := c.VerifyReplaySample(t.Context(), o)
		if err != nil || len(p.Streams) != 1 || p.Next.Through != end || p.Next.After != p.Streams[0].First {
			t.Fatal(p, err)
		}
		appendNotes(t, c, []uuid.UUID{uuid.New()}, 1, nil)
		o.Cursor = p.Next
		next, err := c.VerifyReplaySample(t.Context(), o)
		if err != nil || len(next.Streams) != 1 || next.Next != (ReplayCursor{}) || next.Streams[0].First <= p.Next.After {
			t.Fatal(next, err)
		}
		o.Cursor = ReplayCursor{}
		var seen []int64
		stop := errors.New("done")
		err = c.WatchReplay(t.Context(), o, time.Millisecond, func(p ReplaySample) error {
			seen = append(seen, p.Streams[0].First)
			if len(seen) == 4 {
				return stop
			}
			return nil
		})
		if err != stop || !(seen[0] < seen[1] && seen[1] < seen[2] && seen[3] == seen[0]) {
			t.Fatal(seen, err)
		}
		o.Namespace = "other"
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		err = c.WatchReplay(ctx, o, time.Hour, func(p ReplaySample) error {
			if len(p.Streams) != 0 || p.Next != (ReplayCursor{}) {
				t.Fatal(p)
			}
			cancel()
			return nil
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	})
}

func TestRoadmapReplayOptInAndBounds(t *testing.T) {
	c := &Client{reg: onlineRebuildRegistry(false)}
	o := ReplaySampleOptions{Namespace: "default", Aggregate: "Note"}
	if _, err := c.VerifyReplaySample(t.Context(), o); err == nil {
		t.Fatal("unregistered fold accepted")
	}
	replayNote(c)
	for _, bad := range []ReplaySampleOptions{{Aggregate: "Note"}, {Namespace: "a", Aggregate: "missing"}, {Namespace: "a", Aggregate: "Note", Limit: 129}, {Namespace: "a", Aggregate: "Note", MaxEvents: -1}, {Namespace: "a", Aggregate: "Note", Cursor: ReplayCursor{After: 2, Through: 1}}} {
		if _, err := c.VerifyReplaySample(t.Context(), bad); err == nil {
			t.Fatal(bad)
		}
	}
	if err := c.WatchReplay(t.Context(), o, time.Second, nil); err == nil {
		t.Fatal("nil sink accepted")
	}
}

type replayRawState struct {
	Details json.RawMessage `json:"details"`
}

func (s *replayRawState) Fold(string, any) error {
	s.Details = json.RawMessage(`{"z":9007199254740993,"a":2}`)
	return nil
}

func TestRoadmapReplayStoredJSON(t *testing.T) {
	pagingStores(t, func(t *testing.T, c *Client) {
		o := replayNote(c)
		a := c.reg.Aggregates[0]
		a.NewState = func() AggregateState { return &replayRawState{} }
		a.SnapshotEvery = 1
		id := uuid.New()
		appendNotes(t, c, []uuid.UUID{id}, 1, nil)
		pagingExec(t, c.db, `INSERT INTO loom_snapshots(service,namespace,aggregate_type,aggregate_id,version,state,shape,shape_version) VALUES($1,'default','Note',$2,1,'{"details":{"a":2,"z":9007199254740993}}',$3,1)`, c.reg.Service, id, snapshotShape(a, a.NewState()))
		oneReplay(t, c, o, ReplayVerified)
		pagingExec(t, c.db, `UPDATE loom_snapshots SET state='{"details":{"a":2,"z":9007199254740992}}'`)
		oneReplay(t, c, o, ReplayDrift)
	})
}

func TestRoadmapReplayInterruptedFold(t *testing.T) {
	pagingStores(t, func(t *testing.T, c *Client) {
		o := replayNote(c)
		appendNotes(t, c, []uuid.UUID{uuid.New()}, 3, nil)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		calls := 0
		c.reg.Aggregates[0].NewState = func() AggregateState { return &replayTestFold{step: func() int { calls++; cancel(); return calls }} }
		p, err := c.VerifyReplaySample(ctx, o)
		if !errors.Is(err, context.Canceled) || len(p.Streams) != 0 || calls != 1 {
			t.Fatal(p, err, calls)
		}
		c.reg.Aggregates[0].NewState = func() AggregateState { return &replayTestFold{step: func() int { panic("private application data") }} }
		oneReplay(t, c, o, ReplayUnavailable)
	})
}
