package loom

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestRoadmapRestoreBlockedRead(t *testing.T) {
	for _, pg := range []bool{false, true} {
		t.Run(map[bool]string{false: "SQLite", true: "PostgreSQL"}[pg], func(t *testing.T) {
			ctx := t.Context()
			store := new(testBlocks)
			c, _ := remoteClient(t, pg, store)
			id, seq := startWorkflow(t, ctx, c, "ns", nowUTC().Add(-48*time.Hour))
			c.archiveOffload = true
			if n, err := c.ArchiveEvents(ctx, "Workflow"); err != nil || n != 1 {
				t.Fatalf("archive %d: %v", n, err)
			}
			release := make(chan struct{})
			store.wait = release
			before := store.reads.Load()
			done := make(chan error, 1)
			go func() { _, err := c.RestoreStream(ctx, "Workflow", "ns", id); done <- err }()
			deadline := time.After(5 * time.Second)
			for store.reads.Load() == before {
				select {
				case <-deadline:
					close(release)
					<-done
					t.Fatal("restore did not open archive")
				case <-time.After(time.Millisecond):
				}
			}
			if pg {
				if held := c.pool.Stat().AcquiredConns(); held != 0 {
					t.Errorf("restore retained %d PostgreSQL connections during GET", held)
				}
			} else if held := c.db.(*sqliteStorage).db.Stats().InUse; held != 0 {
				t.Errorf("restore retained %d SQLite connections during GET", held)
			}
			writeCtx, cancel := context.WithTimeout(ctx, time.Second)
			_, err := c.db.Exec(writeCtx, `UPDATE loom_events SET archive_state=archive_state WHERE global_seq=$1`, seq)
			cancel()
			close(release)
			restoreErr := <-done
			if err != nil {
				t.Fatalf("independent SQL writer blocked by cloud read: %v", err)
			}
			if restoreErr != nil {
				t.Fatal(restoreErr)
			}
		})
	}
}

func appendRestoreVersions(t *testing.T, c *Client, ns string, id uuid.UUID, first, last int, at time.Time) {
	t.Helper()
	ctx := t.Context()
	tx, err := c.db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	var events []*Event
	for v := first; v <= last; v++ {
		events = append(events, &Event{Service: c.reg.Service, Namespace: ns, AggregateType: "Workflow", AggregateID: id, Version: v, Type: "Started", SchemaVersion: 1, At: at, Data: map[string]any{"v": v}})
	}
	if err := c.appendEvents(ctx, tx, events); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

// Gate just the last object's GET so the first page is already staged.
type restoreGate struct {
	*testBlocks
	key              string
	entered, release chan struct{}
}

func (g *restoreGate) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	if key == g.key {
		close(g.entered)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-g.release:
		}
	}
	return g.testBlocks.Open(ctx, key)
}

func TestRoadmapRestoreMultipleBatches(t *testing.T) {
	for _, pg := range []bool{false, true} {
		t.Run(map[bool]string{false: "SQLite", true: "PostgreSQL"}[pg], func(t *testing.T) {
			ctx := t.Context()
			store := new(testBlocks)
			c, _ := remoteClient(t, pg, store)
			tmp := t.TempDir()
			t.Setenv("TMPDIR", tmp)
			id := uuid.New()
			old := nowUTC().Add(-48 * time.Hour)
			const lastRemote = maxBlockEvents + 1
			appendRestoreVersions(t, c, "ns", id, 1, lastRemote, old)
			c.archiveOffload = true
			if n, err := c.ArchiveEvents(ctx, "Workflow"); err != nil || n != lastRemote {
				t.Fatalf("offload %d: %v", n, err)
			}
			c.archiveOffload = false
			appendRestoreVersions(t, c, "ns", id, lastRemote+1, lastRemote+1, old)
			appendRestoreVersions(t, c, "other", id, 1, 1, old)
			if n, err := c.ArchiveEvents(ctx, "Workflow"); err != nil || n != 2 {
				t.Fatalf("local archive %d: %v", n, err)
			}
			refAt := func(version int) archiveRef {
				t.Helper()
				var packed []byte
				if err := c.db.QueryRow(ctx, `SELECT packed FROM loom_event_archive JOIN loom_events ON seq=global_seq WHERE namespace=$1 AND version=$2`, "ns", version).Scan(&packed); err != nil {
					t.Fatal(err)
				}
				ref, err := decodeArchiveRef(packed)
				if err != nil {
					t.Fatal(err)
				}
				return ref
			}
			firstKey := blockKey(refAt(1).Digest)
			lastKey := blockKey(refAt(lastRemote).Digest)
			if firstKey == lastKey {
				t.Fatal("expected separate blocks")
			}
			initialReads := store.reads.Load()
			c.retentionDryRun = true
			if n, err := c.RestoreStream(ctx, "Workflow", "ns", id); n != 0 || err == nil {
				t.Fatalf("dry run: %d %v", n, err)
			}
			c.retentionDryRun = false
			if n, err := c.RestoreStream(ctx, "Workflow", "missing", id); n != 0 || err != nil {
				t.Fatalf("empty stream: %d %v", n, err)
			}
			if store.reads.Load() != initialReads {
				t.Fatal("dry run or empty restore downloaded an archive")
			}

			for _, scenario := range []string{"corrupt", "replace packed", "append", "delete", "cancel"} {
				t.Run(scenario, func(t *testing.T) {
					if scenario == "delete" {
						appendRestoreVersions(t, c, "ns", id, lastRemote+3, lastRemote+3, nowUTC())
					}
					c.ClearArchiveCache()
					g := &restoreGate{testBlocks: store, key: lastKey, entered: make(chan struct{}), release: make(chan struct{})}
					c.archiveStore = g
					restoreCtx, cancel := context.WithCancel(ctx)
					defer cancel()
					type result struct {
						n   int
						err error
					}
					done := make(chan result, 1)
					go func() { n, err := c.RestoreStream(restoreCtx, "Workflow", "ns", id); done <- result{n, err} }()
					release := sync.OnceFunc(func() { close(g.release) })
					defer release()
					select {
					case <-g.entered:
					case r := <-done:
						t.Fatalf("early return: %+v", r)
					case <-time.After(10 * time.Second):
						t.Fatal("last block was never requested")
					}
					entries, err := os.ReadDir(tmp)
					if err != nil || len(entries) != 1 {
						t.Fatalf("staged files: %v %v", entries, err)
					}
					info, err := entries[0].Info()
					if err != nil {
						t.Fatal(err)
					}
					if info.Mode().Perm()&0077 != 0 {
						t.Fatalf("spool permissions %v", info.Mode())
					}
					spooled, err := os.ReadFile(filepath.Join(tmp, info.Name()))
					if err != nil || !bytes.Equal(spooled, store.objects[firstKey]) {
						t.Fatalf("expected only the first block's ciphertext: %v", err)
					}
					switch scenario {
					case "corrupt":
						original := store.objects[lastKey]
						store.objects[lastKey] = []byte("corrupt")
						defer func() { store.objects[lastKey] = original }()
					case "replace packed":
						packed, err := packEvent([]byte(`{"replacement":true}`))
						if err != nil {
							t.Fatal(err)
						}
						tag, err := c.db.Exec(ctx, `UPDATE loom_event_archive SET packed=$1 WHERE seq=(SELECT global_seq FROM loom_events WHERE namespace=$2 AND version=$3)`, packed, "ns", lastRemote+1)
						if err != nil || tag.RowsAffected() != 1 {
							t.Fatalf("replace: %v", err)
						}
					case "append":
						appendRestoreVersions(t, c, "ns", id, lastRemote+2, lastRemote+2, nowUTC())
					case "delete":
						tag, err := c.db.Exec(ctx, `DELETE FROM loom_events WHERE aggregate_id=$1 AND namespace=$2 AND version=$3`, id, "ns", lastRemote+3)
						if err != nil || tag.RowsAffected() != 1 {
							t.Fatalf("delete: %v", err)
						}
					case "cancel":
						cancel()
					}
					if scenario != "cancel" {
						release()
					}
					select {
					case r := <-done:
						if r.n != 0 || r.err == nil {
							t.Fatalf("expected atomic failure: %+v", r)
						}
						if scenario == "cancel" && !errors.Is(r.err, context.Canceled) {
							t.Fatal(r.err)
						}
						if (scenario == "replace packed" || scenario == "append" || scenario == "delete") && !errors.Is(r.err, errRestoreChanged) {
							t.Fatal(r.err)
						}
					case <-time.After(10 * time.Second):
						t.Fatal("restore did not finish")
					}
					if n := countRows(t, ctx, c, "loom_events", "archive_state=2"); n != 0 {
						t.Fatalf("%d partial pins", n)
					}
					if n := countRows(t, ctx, c, "loom_event_archive", "1=1"); n != lastRemote+2 {
						t.Fatalf("only %d archives remain", n)
					}
					if entries, err := os.ReadDir(tmp); err != nil || len(entries) != 0 {
						t.Fatalf("spool cleanup: %v %v", entries, err)
					}
				})
			}
			c.archiveStore = store
			if n, err := c.RestoreStream(ctx, "Workflow", "ns", id); err != nil || n != lastRemote+1 {
				t.Fatalf("retry: %d %v", n, err)
			}
			rows, err := c.db.Query(ctx, `SELECT version, data::text FROM loom_events WHERE namespace=$1 AND archive_state=2 ORDER BY version`, "ns")
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			for rows.Next() {
				var version int
				var raw string
				if err := rows.Scan(&version, &raw); err != nil {
					t.Fatal(err)
				}
				if version <= lastRemote {
					var data struct{ V int }
					if err := json.Unmarshal([]byte(raw), &data); err != nil || data.V != version {
						t.Fatalf("version %d restored as %s: %v", version, raw, err)
					}
				}
			}
			if err := rows.Err(); err != nil {
				t.Fatal(err)
			}
			rows.Close()
			if n, err := c.ArchiveEvents(ctx, "Workflow"); err != nil || n != 0 {
				t.Fatalf("sweep after restore: %d %v", n, err)
			}
			if n := countRows(t, ctx, c, "loom_events", "archive_state=2 AND namespace='ns'"); n != lastRemote+1 {
				t.Fatalf("pinned %d", n)
			}
			if n := countRows(t, ctx, c, "loom_events", "archive_state=1 AND namespace='other'"); n != 1 {
				t.Fatal("changed other namespace")
			}
			if n, err := c.RestoreStream(ctx, "Workflow", "ns", id); n != 0 || err != nil {
				t.Fatalf("repeat: %d %v", n, err)
			}
		})
	}
}
