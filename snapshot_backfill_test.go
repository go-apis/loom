package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/e2e"
)

// withoutSnapshots deletes what the dispatches saved, as if @snapshot had been
// added after them.
func withoutSnapshots(t testing.TB, c *Client, ids ...uuid.UUID) {
	t.Helper()
	for _, id := range ids {
		pagingExec(t, c.db, "DELETE FROM loom_snapshots WHERE aggregate_id=$1", id)
	}
}

func backfill(t testing.TB, c *Client, o SnapshotBackfillOptions) (SnapshotCounts, map[uuid.UUID]SnapshotStream) {
	t.Helper()
	streams := map[uuid.UUID]SnapshotStream{}
	o.Progress = func(p SnapshotBackfill) error {
		for _, s := range p.Batch {
			streams[s.ID] = s
		}
		return nil
	}
	r, err := c.BackfillSnapshots(t.Context(), o)
	if err != nil || !r.Done || len(r.Aggregates) != 1 {
		t.Fatalf("%+v: %v", r, err)
	}
	return r.Aggregates[0], streams
}

// allSnapshots is the table as text, to see that nothing changed.
func allSnapshots(t testing.TB, c *Client) string {
	t.Helper()
	rows, err := c.db.Query(t.Context(), `SELECT aggregate_id, version, COALESCE(shape, ''), COALESCE(shape_version, 0), state FROM loom_snapshots ORDER BY aggregate_id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var b strings.Builder
	for rows.Next() {
		var id uuid.UUID
		var r shapeRow
		if err := rows.Scan(&id, &r.version, &r.shape, &r.shapeVersion, &r.state); err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(&b, "%s %+v\n", id, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return b.String()
}

func TestBackfillSnapshots(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		blocks := new(testBlocks)
		c := shapeBase.client(t, store, blocks, true)
		reset := func(t *testing.T) {
			pagingExec(t, c.db, "DELETE FROM loom_events")
			pagingExec(t, c.db, "DELETE FROM loom_snapshots")
		}

		t.Run("plan and apply", func(t *testing.T) {
			reset(t)
			ids := map[string]uuid.UUID{}
			for name, n := range map[string]int{"missing": 9, "stale": 9, "shape": 5, "unmarked": 5, "current": 7, "short": 3} {
				ids[name] = uuid.New()
				shapeEdits(t, c, ids[name], n)
			}
			// Old archived events that need an upcast, in the stream without a snapshot.
			storeAsVersion1(t, c, ids["missing"])
			archiveShapeEvents(t, c, 38)
			withoutSnapshots(t, c, ids["missing"])
			// A snapshot of version 3 with the right shape: 4 was crossed without one.
			tx, err := c.db.Begin(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if err := c.writeSnapshot(t.Context(), tx, c.reg.Aggregates[0], "default", ids["stale"], []byte(shapeBase.want(3)), 3, c.reg.Aggregates[0].StateShape); err != nil {
				t.Fatal(err)
			}
			if err := tx.Commit(t.Context()); err != nil {
				t.Fatal(err)
			}
			pagingExec(t, c.db, "UPDATE loom_snapshots SET shape='another' WHERE aggregate_id=$1", ids["shape"])
			pagingExec(t, c.db, "UPDATE loom_snapshots SET shape=NULL, shape_version=NULL WHERE aggregate_id=$1", ids["unmarked"])

			before := allSnapshots(t, c)
			plan := SnapshotCounts{Aggregate: "Doc", Streams: 6, Short: 1, Current: 1, Missing: 1, Stale: 1, OtherShape: 2, Planned: 4}
			n, streams := backfill(t, c, SnapshotBackfillOptions{})
			if n != plan || len(streams) != 4 || streams[ids["missing"]].Found != SnapshotMissing || streams[ids["stale"]].Found != SnapshotStale ||
				streams[ids["shape"]].Found != SnapshotOtherShape || streams[ids["unmarked"]].Found != SnapshotOtherShape {
				t.Fatalf("planned %+v: %+v", n, streams)
			}
			rebuild := plan
			rebuild.Planned = 5
			if n, _ := backfill(t, c, SnapshotBackfillOptions{Rebuild: true}); n != rebuild {
				t.Fatalf("planned a rebuild of %+v", n)
			}
			if after := allSnapshots(t, c); after != before {
				t.Fatalf("a plan wrote\n%s\nover\n%s", after, before)
			}

			current := snapshotRow(t, c, ids["current"])
			applied := plan
			applied.Saved = 4
			if n, streams := backfill(t, c, SnapshotBackfillOptions{Apply: true}); n != applied {
				t.Fatalf("applied %+v: %+v", n, streams)
			}
			if row := snapshotRow(t, c, ids["current"]); row != current {
				t.Fatalf("replaced a current one: %+v", row)
			}
			reads := blocks.reads.Load()
			for name, version := range map[string]int{"missing": 9, "stale": 9, "shape": 5, "unmarked": 5} {
				row := snapshotRow(t, c, ids[name])
				if row.version != version || row.shapeVersion != version || row.shape != c.reg.Aggregates[0].StateShape || strings.Contains(row.state, shapeTins(version)) {
					t.Fatalf("%s: saved %+v", name, row)
				}
				checkShapeLoads(t, c, ids[name], version, shapeBase.want(version))
			}
			if n := blocks.reads.Load() - reads; n != 0 {
				t.Fatalf("the saved snapshots are not used: %d archive reads", n)
			}

			before = allSnapshots(t, c)
			if n, _ := backfill(t, c, SnapshotBackfillOptions{Apply: true}); n.Planned != 0 || n.Saved != 0 || n.Current != 5 {
				t.Fatalf("a repeat run: %+v", n)
			}
			if after := allSnapshots(t, c); after != before {
				t.Fatal("a repeat run wrote")
			}
		})

		t.Run("rebuild", func(t *testing.T) {
			reset(t)
			id, moved := uuid.New(), uuid.New()
			shapeEdits(t, c, id, 4)
			shapeEdits(t, c, moved, 6)
			// As a fold that was corrected since would have saved them.
			pagingExec(t, c.db, `UPDATE loom_snapshots SET state='{"title":"wrong","count":4,"tin":""}'`)
			if n, _ := backfill(t, c, SnapshotBackfillOptions{Apply: true}); n.Planned != 0 || n.Current != 2 {
				t.Fatalf("without a rebuild: %+v", n)
			}
			if n, _ := backfill(t, c, SnapshotBackfillOptions{Apply: true, Rebuild: true}); n.Planned != 2 || n.Saved != 2 {
				t.Fatalf("rebuilt %+v", n)
			}
			checkShapeLoads(t, c, id, 4, shapeBase.want(4))
			checkShapeLoads(t, c, moved, 6, shapeBase.want(6))
			before := allSnapshots(t, c)
			if n, _ := backfill(t, c, SnapshotBackfillOptions{Apply: true, Rebuild: true}); n.Unchanged != 2 || n.Saved != 0 {
				t.Fatalf("rebuilt again: %+v", n)
			}
			if after := allSnapshots(t, c); after != before {
				t.Fatal("a repeated rebuild wrote")
			}
		})

		t.Run("shredded", func(t *testing.T) {
			reset(t)
			id := uuid.New()
			shapeEdits(t, c, id, 5)
			withoutSnapshots(t, c, id)
			// The key is in the serving client's cache, as after a shred by another instance.
			for _, table := range []string{"loom_keys", "loom_key_aliases"} {
				pagingExec(t, c.db, "DELETE FROM "+table+" WHERE stream_id=$1", id)
			}
			if n, streams := backfill(t, c, SnapshotBackfillOptions{Apply: true}); n.Saved != 1 {
				t.Fatalf("%+v: %+v", n, streams)
			}
			want := `{"title":"title 5","count":5,"tin":""}`
			fresh := shapeBase.client(t, store, blocks, true)
			checkShapeLoads(t, fresh, id, 5, want)
			var keys int
			if err := c.db.QueryRow(t.Context(), "SELECT count(*) FROM loom_keys WHERE stream_id=$1", id).Scan(&keys); err != nil || keys != 0 {
				t.Fatalf("%d keys were made for a shredded stream: %v", keys, err)
			}
			withoutSnapshots(t, c, id)
			checkShapeLoads(t, fresh, id, 5, want) // the events still fold

			// The event's title is readable for good. A state that seals it has no key to do so.
			sealed := shapeBase
			sealed.fields, sealed.sealed = "title: string @pii\n count: int\n tin: string @pii", []string{"tin", "title"}
			if n, streams := backfill(t, sealed.client(t, store, blocks, true), SnapshotBackfillOptions{Apply: true}); n.Failed != 1 || streams[id].Reason != SnapshotUnsealable {
				t.Fatalf("%+v: %+v", n, streams)
			}
		})

		t.Run("streams that cannot be folded", func(t *testing.T) {
			reset(t)
			ids := map[string]uuid.UUID{}
			for _, name := range []string{"good", "gap", "undecodable", "unreadable", "ahead", "also good"} {
				ids[name] = uuid.New()
				shapeEdits(t, c, ids[name], 5)
			}
			pagingExec(t, c.db, "UPDATE loom_events SET at=$1 WHERE aggregate_id=$2", nowUTC().Add(-48*time.Hour), ids["unreadable"])
			if n, err := c.ArchiveEvents(t.Context(), "Doc"); err != nil || n != 5 {
				t.Fatal(n, err)
			}
			pagingExec(t, c.db, "DELETE FROM loom_event_archive WHERE seq=(SELECT min(global_seq) FROM loom_events WHERE aggregate_id=$1)", ids["unreadable"])
			pagingExec(t, c.db, "UPDATE loom_snapshots SET shape='another'")
			pagingExec(t, c.db, "DELETE FROM loom_events WHERE aggregate_id=$1 AND version=2", ids["gap"])
			pagingExec(t, c.db, `UPDATE loom_events SET data='{"count":"private value"}' WHERE aggregate_id=$1 AND version=3`, ids["undecodable"])
			pagingExec(t, c.db, "UPDATE loom_snapshots SET version=90 WHERE aggregate_id=$1", ids["ahead"])
			left := snapshotRow(t, c, ids["gap"])
			n, streams := backfill(t, c, SnapshotBackfillOptions{Apply: true, Batch: 2})
			if n.Saved != 2 || n.Failed != 4 || n.Ahead != 1 {
				t.Fatalf("%+v: %+v", n, streams)
			}
			for name, want := range map[string]SnapshotReason{"gap": SnapshotIncomplete, "undecodable": SnapshotUndecodable, "unreadable": SnapshotUnreadable, "ahead": SnapshotIsAhead} {
				if s := streams[ids[name]]; s.Outcome != SnapshotFailed || s.Reason != want || (s.Detail != "") != (name == "unreadable") {
					t.Fatalf("%s: %+v", name, s)
				}
			}
			if s := streams[ids["undecodable"]]; s.EventVersion != 3 || s.EventType != "Edited" {
				t.Fatalf("%+v", s)
			}
			if raw, _ := json.Marshal(streams); strings.Contains(string(raw), "private value") {
				t.Fatalf("shows an event: %s", raw)
			}
			if row := snapshotRow(t, c, ids["gap"]); row != left {
				t.Fatalf("changed %+v to %+v", left, row)
			}
			if row := snapshotRow(t, c, ids["ahead"]); row.version != 90 {
				t.Fatalf("replaced a newer one: %+v", row)
			}
		})

		t.Run("code that fails", func(t *testing.T) {
			reset(t)
			panics, fails, good := uuid.New(), uuid.New(), uuid.New()
			for _, id := range []uuid.UUID{panics, fails, good} {
				shapeEdits(t, c, id, 5)
			}
			withoutSnapshots(t, c, panics, fails, good)
			broken := shapeBase
			broken.state = func() AggregateState {
				return &hookedState{AggregateState: shapeBase.state(), hook: func(e *shapeEdit) error {
					switch {
					case e.Count == 2 && e.Owner == "panic":
						panic("private value")
					case e.Count == 2 && e.Owner == "fail":
						return errors.New("private value")
					}
					return nil
				}}
			}
			for id, owner := range map[uuid.UUID]string{panics: "panic", fails: "fail"} {
				pagingExec(t, c.db, `UPDATE loom_events SET data=$2 WHERE aggregate_id=$1 AND version=2`, id, fmt.Sprintf(`{"title":"title 2","count":2,"owner":%q}`, owner))
			}
			n, streams := backfill(t, broken.client(t, store, blocks, true), SnapshotBackfillOptions{Apply: true})
			if n.Saved != 1 || n.Failed != 2 || streams[panics].Reason != SnapshotPanicked || streams[fails].Reason != SnapshotFoldFailed || streams[panics].EventVersion != 2 {
				t.Fatalf("%+v: %+v", n, streams)
			}
			if raw, _ := json.Marshal(streams); strings.Contains(string(raw), "private value") {
				t.Fatalf("shows an error of the fold: %s", raw)
			}
		})
	})
}

// hookedState calls hook before each fold.
type hookedState struct {
	AggregateState
	hook func(*shapeEdit) error
}

func (s *hookedState) Fold(typ string, data any) error {
	if err := s.hook(data.(*shapeEdit)); err != nil {
		return err
	}
	return s.AggregateState.Fold(typ, data)
}
func (s *hookedState) MarshalJSON() ([]byte, error)    { return json.Marshal(s.AggregateState) }
func (s *hookedState) UnmarshalJSON(data []byte) error { return json.Unmarshal(data, s.AggregateState) }

// TestBackfillSnapshotsDuringDispatch stops the backfill inside a fold and
// changes the stream meanwhile. Every change here would wait for ever if the
// fold held the log lock, or SQLite's writer.
func TestBackfillSnapshotsDuringDispatch(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, test := range []struct {
			name    string
			rebuild bool
			while   func(t *testing.T, c *Client, id uuid.UUID)
			outcome SnapshotOutcome
			version int // of the snapshot after it, 0 for none
			loads   int // the version of the state after it
			want    string
		}{
			{"a newer snapshot stays", false, func(t *testing.T, c *Client, id uuid.UUID) { shapeEdits(t, c, id, 3) }, SnapshotOvertaken, 8, 8, shapeBase.want(8)},
			{"a rebuild takes in the newer events", true, func(t *testing.T, c *Client, id uuid.UUID) { shapeEdits(t, c, id, 3) }, SnapshotUnchanged, 8, 8, shapeBase.want(8)},
			{"no snapshot was due", false, func(t *testing.T, c *Client, id uuid.UUID) { shapeEdits(t, c, id, 1) }, SnapshotSaved, 5, 6, shapeBase.want(6)},
			{"a shred", false, func(t *testing.T, c *Client, id uuid.UUID) {
				if err := c.Shred(t.Context(), "default", id); err != nil {
					t.Fatal(err)
				}
			}, SnapshotSaved, 5, 5, `{"title":"title 5","count":5,"tin":""}`},
			{"a deletion", false, func(t *testing.T, c *Client, id uuid.UUID) {
				if _, err := c.DeleteStream(t.Context(), "default", id); err != nil {
					t.Fatal(err)
				}
			}, SnapshotGone, 0, 0, `{"title":"","count":0,"tin":""}`},
		} {
			t.Run(test.name, func(t *testing.T) {
				c := shapeBase.client(t, store, nil, true)
				pagingExec(t, c.db, "DELETE FROM loom_events")
				pagingExec(t, c.db, "DELETE FROM loom_snapshots")
				id := uuid.New()
				shapeEdits(t, c, id, 5)
				withoutSnapshots(t, c, id)

				inside, goOn := make(chan struct{}), make(chan struct{})
				stops := 0
				slow := shapeBase
				slow.state = func() AggregateState {
					return &hookedState{AggregateState: shapeBase.state(), hook: func(e *shapeEdit) error {
						if e.Count == 3 && stops == 0 {
							stops++
							close(inside)
							<-goOn
						}
						return nil
					}}
				}
				type answer struct {
					report SnapshotBackfill
					stream SnapshotStream
					err    error
				}
				done := make(chan answer, 1)
				backfiller := slow.client(t, store, nil, true)
				go func() {
					var a answer
					a.report, a.err = backfiller.BackfillSnapshots(t.Context(), SnapshotBackfillOptions{Apply: true, Rebuild: test.rebuild,
						Progress: func(p SnapshotBackfill) error { a.stream = p.Batch[0]; return nil }})
					done <- a
				}()
				select {
				case <-inside:
				case a := <-done:
					t.Fatalf("did not fold: %+v", a)
				}
				func() {
					defer close(goOn)
					test.while(t, c, id)
				}()
				var a answer
				select {
				case a = <-done:
				case <-time.After(30 * time.Second):
					t.Fatal("the backfill does not end")
				}
				if a.err != nil || a.stream.Outcome != test.outcome {
					t.Fatalf("%+v", a)
				}
				if test.version == 0 {
					if all := allSnapshots(t, c); all != "" {
						t.Fatalf("a deleted stream has a snapshot: %s", all)
					}
				} else if row := snapshotRow(t, c, id); row.version != test.version {
					t.Fatalf("snapshot %+v, want version %d", row, test.version)
				}
				checkShapeLoads(t, c, id, test.loads, test.want)
			})
		}

		// The condition of the save by itself: a fold that is older than the row.
		t.Run("the save keeps a newer one", func(t *testing.T) {
			c := shapeBase.client(t, store, nil, true)
			id := uuid.New()
			shapeEdits(t, c, id, 5)
			withoutSnapshots(t, c, id)
			b := &snapshotBackfill{c: c, reader: c.historyReader(), report: new(SnapshotBackfill)}
			s := &SnapshotStream{Aggregate: "Doc", Namespace: "default", ID: id}
			pagingExec(t, c.db, `INSERT INTO loom_shred_epochs(service,epoch) VALUES ('shapes',0) ON CONFLICT DO NOTHING`)
			ctx := context.WithValue(t.Context(), rebuildRedactions{}, map[string]bool{})
			folded, outcome, err := b.fold(ctx, c.reg.Aggregates[0], s)
			if err != nil || outcome != "" || folded.version != 5 {
				t.Fatal(folded, outcome, err)
			}
			shapeEdits(t, c, id, 3)
			// also when a build with another state saved it
			pagingExec(t, c.db, "UPDATE loom_snapshots SET shape='another' WHERE aggregate_id=$1", id)
			newer := snapshotRow(t, c, id)
			if outcome, err := b.save(ctx, c.reg.Aggregates[0], s, folded); err != nil || outcome != "" {
				t.Fatal(outcome, err)
			}
			if row := snapshotRow(t, c, id); newer.version != 8 || row != newer {
				t.Fatalf("replaced %+v by %+v", newer, row)
			}

			// DeleteStream has deleted the rows, and not yet shredded the key.
			pagingExec(t, c.db, "DELETE FROM loom_events WHERE aggregate_id=$1", id)
			withoutSnapshots(t, c, id)
			if outcome, err := b.save(ctx, c.reg.Aggregates[0], s, folded); err != nil || outcome != "" {
				t.Fatal(outcome, err)
			}
			var left int
			if err := c.db.QueryRow(ctx, "SELECT count(*) FROM loom_snapshots WHERE aggregate_id=$1", id).Scan(&left); err != nil || left != 0 {
				t.Fatalf("a deleted stream has %d snapshots: %v", left, err)
			}
		})
	})
}

func TestBackfillSnapshotsResumes(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		c := shapeBase.client(t, store, nil, true)
		const streams = 9
		type key struct {
			ns string
			id uuid.UUID
		}
		var all []key
		for i := range streams {
			// uuid.Nil is an id like any other, and the first of its namespace
			k := key{[]string{"a/b", "default", "west"}[i%3], uuid.New()}
			if i == 0 {
				k.id = uuid.Nil
			}
			all = append(all, k)
			for range 4 {
				if err := c.Dispatch(t.Context(), &shapeEditCmd{CommandBase{Namespace: k.ns, AggregateID: k.id}}); err != nil {
					t.Fatal(err)
				}
			}
		}
		saved := func() int {
			var n int
			if err := c.db.QueryRow(t.Context(), "SELECT count(*) FROM loom_snapshots").Scan(&n); err != nil {
				t.Fatal(err)
			}
			return n
		}
		for _, cursor := range []bool{true, false} {
			t.Run(fmt.Sprintf("cursor=%t", cursor), func(t *testing.T) {
				pagingExec(t, c.db, "DELETE FROM loom_snapshots")

				// The run ends within the fifth stream, in the middle of a batch.
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				folds := 0
				stopped := shapeBase
				stopped.state = func() AggregateState {
					return &hookedState{AggregateState: shapeBase.state(), hook: func(*shapeEdit) error {
						if folds++; folds == 4*4+2 {
							cancel()
						}
						return nil
					}}
				}
				var sizes []int
				first, err := stopped.client(t, store, nil, true).BackfillSnapshots(ctx, SnapshotBackfillOptions{Apply: true, Batch: 3,
					Progress: func(p SnapshotBackfill) error { sizes = append(sizes, len(p.Batch)); return nil }})
				if !errors.Is(err, context.Canceled) || first.Done || first.Aggregates[0].Saved != 4 || saved() != 4 || !slices.Equal(sizes, []int{3}) {
					t.Fatalf("%+v, batches %v, %d saved: %v", first, sizes, saved(), err)
				}
				before := allSnapshots(t, c)

				rest := SnapshotBackfillOptions{Apply: true, Batch: 2}
				looked := streams
				if cursor {
					looked = streams - 4
					text, err := first.Next.MarshalText()
					if err != nil || rest.After.UnmarshalText(text) != nil || rest.After != first.Next {
						t.Fatalf("%s: %+v, %v", text, rest.After, err)
					}
				}
				n, _ := backfill(t, c, rest)
				if n.Streams != looked || n.Planned != streams-4 || n.Saved != streams-4 || saved() != streams {
					t.Fatalf("the rest: %+v, %d saved", n, saved())
				}
				for line := range strings.Lines(before) {
					if !strings.Contains(allSnapshots(t, c), line) {
						t.Fatalf("saved again: %s", line)
					}
				}
				before = allSnapshots(t, c)
				if n, _ := backfill(t, c, SnapshotBackfillOptions{Apply: true}); n.Current != streams || n.Planned != 0 || allSnapshots(t, c) != before {
					t.Fatalf("a repeat run: %+v", n)
				}
			})
		}

		n, _ := backfill(t, c, SnapshotBackfillOptions{Namespace: "a/b"})
		if n.Streams != 3 {
			t.Fatalf("one namespace: %+v", n)
		}
		stop := errors.New("stop")
		if _, err := c.BackfillSnapshots(t.Context(), SnapshotBackfillOptions{Progress: func(SnapshotBackfill) error { return stop }}); err != stop {
			t.Fatal(err)
		}
		for _, bad := range []SnapshotBackfillOptions{{Batch: -1}, {Batch: 1001}, {Aggregate: "Other"}, {Namespace: "west", After: SnapshotCursor{"a/b", "Doc", uuid.New()}}, {After: SnapshotCursor{"west", "Other", uuid.New()}}} {
			if _, err := c.BackfillSnapshots(t.Context(), bad); err == nil {
				t.Fatalf("took %+v", bad)
			}
		}
	})
}
