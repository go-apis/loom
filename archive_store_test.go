package loom

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
)

type testBlocks struct {
	mu              sync.Mutex
	objects         map[string][]byte
	reads           atomic.Int64
	failed, corrupt bool
	afterPut        func()
	wait            <-chan struct{}
}

func (s *testBlocks) CreateArchive(ctx context.Context, k string, data []byte) error {
	if s.failed {
		return errors.New("write refused")
	}
	s.mu.Lock()
	if s.objects == nil {
		s.objects = make(map[string][]byte)
	}
	if _, ok := s.objects[k]; ok {
		s.mu.Unlock()
		return errors.New("refuse to overwrite")
	}
	s.objects[k] = bytes.Clone(data)
	s.mu.Unlock()
	if s.afterPut != nil {
		s.afterPut()
	}
	return nil
}
func (s *testBlocks) Open(ctx context.Context, k string) (io.ReadCloser, error) {
	s.reads.Add(1)
	if s.wait != nil {
		select {
		case <-s.wait:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	data, ok := s.objects[k]
	if !ok {
		return nil, errors.New("object unavailable")
	}
	if s.corrupt {
		data = []byte("bad")
	}
	return io.NopCloser(bytes.NewReader(data)), nil
}
func remoteClient(t *testing.T, pg bool, s *testBlocks) (*Client, Config) {
	t.Helper()
	reg := retentionTestRegistry("cloud")
	reg.Aggregates[0].Look = nil
	reg.Aggregates[0].ArchiveDays = 1
	cfg := Config{Registry: reg, ArchiveStore: s}
	if pg {
		cfg.DB = checkpointPG(t, nil)
	} else {
		cfg.SQLitePath = filepath.Join(t.TempDir(), "archive.db")
	}
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !pg {
		t.Cleanup(func() { c.db.(*sqliteStorage).db.Close() })
	}
	return c, cfg
}
func TestArchiveRemoteRoundTrip(t *testing.T) {
	for _, pg := range []bool{false, true} {
		t.Run(map[bool]string{false: "SQLite", true: "PostgreSQL"}[pg], func(t *testing.T) {
			ctx := t.Context()
			s := new(testBlocks)
			c, cfg := remoteClient(t, pg, s)
			old := nowUTC().Add(-48 * time.Hour)
			id, first := startWorkflow(t, ctx, c, "ns", old)
			for range 99 {
				startWorkflow(t, ctx, c, "ns", old)
			}
			if _, err := c.db.Exec(ctx, `UPDATE loom_events SET data=$1::jsonb WHERE global_seq=$2`, `{"detail":"audit-test-canary"}`, first); err != nil {
				t.Fatal(err)
			}
			original, err := c.QueryLog(ctx, LogQuery{Ascending: true, Limit: 100})
			if err != nil || len(original) != 100 {
				t.Fatalf("seed: %v count=%d", err, len(original))
			}
			if n, err := c.ArchiveEvents(ctx, "Workflow"); err != nil || n != 100 {
				t.Fatalf("local archive %d: %v", n, err)
			}
			if len(s.objects) != 0 {
				t.Fatal("offloaded without opt-in")
			}
			if n, err := c.OffloadArchives(ctx, "Workflow"); err != nil || n != 100 {
				t.Fatalf("offload %d: %v", n, err)
			}
			if n, err := c.OffloadArchives(ctx, "Workflow"); err != nil || n != 0 || len(s.objects) != 1 || s.reads.Load() != 1 {
				t.Fatalf("retry n=%d objects=%d reads=%d err=%v", n, len(s.objects), s.reads.Load(), err)
			}
			for key, blob := range s.objects {
				if key != blockKey(sha256.Sum256(blob)) || bytes.Contains(blob, []byte("audit-test-canary")) {
					t.Fatal("unexpected object name or content")
				}
			}
			restart, err := New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			if !pg {
				defer restart.db.(*sqliteStorage).db.Close()
			}
			if err := restart.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			for range 2 {
				got, err := restart.QueryLog(ctx, LogQuery{Ascending: true, Limit: 100})
				if err != nil || len(got) != 100 {
					t.Fatalf("query after restart: %d: %v", len(got), err)
				}
				for i, e := range got {
					if e.GlobalSeq != original[i].GlobalSeq || !bytes.Equal(e.Data, original[i].Data) {
						t.Fatalf("payload mismatch %d", i)
					}
				}
			}
			preview, err := restart.PreviewRetention(ctx)
			if err != nil || len(preview) != 1 || preview[0].Offloaded != 100 || preview[0].Archived != 100 {
				t.Fatalf("remote preview: %+v %v", preview, err)
			}
			stats := restart.ArchiveCacheStats()
			t.Logf("100 events × 2 reads, 1 object: %+v", stats)
			if stats.Downloads != 1 || stats.Hits != 199 || s.reads.Load() != 2 {
				t.Fatalf("expected one download plus mandatory readback: %+v", stats)
			}
			if err := restart.RebuildOnline(ctx, "Workflows", nil); err != nil {
				t.Fatal(err)
			}
			if _, v, err := restart.Load(ctx, "Workflow", "ns", id); v != 1 || err != nil {
				t.Fatalf("load %d: %v", v, err)
			}
			pub, priv, err := ed25519.GenerateKey(nil)
			if err != nil {
				t.Fatal(err)
			}
			var exported bytes.Buffer
			if _, err := restart.ExportEvents(ctx, &exported, ExportOptions{Signer: Ed25519Signer("demo", priv)}); err != nil {
				t.Fatal(err)
			}
			if _, err := VerifyExport(&exported, Ed25519Verifier(pub), nil); err != nil {
				t.Fatal(err)
			}
			if _, err := restart.ForkStream(ctx, ForkOptions{Aggregate: "Workflow", Namespace: "ns", ID: id, ToNamespace: "copy"}); err != nil {
				t.Fatal(err)
			}
			if n, err := restart.RestoreStream(ctx, "Workflow", "ns", id); err != nil || n != 1 {
				t.Fatalf("restore %d: %v", n, err)
			}
			if s.reads.Load() != 2 {
				t.Fatalf("warm readers downloaded %d times", s.reads.Load())
			}
			c.archiveStore = nil
			if _, v, err := c.Load(ctx, "Workflow", "ns", id); err != nil || v != 1 {
				t.Fatalf("restored event still needs GCS %v", err)
			}
			if _, err := c.QueryLog(ctx, LogQuery{Limit: 100}); err == nil {
				t.Fatal("remote readers must fail closed without credentials")
			}
		})
	}
}

func TestArchiveRemoteFailures(t *testing.T) {
	for _, pg := range []bool{false, true} {
		t.Run(map[bool]string{false: "SQLite", true: "PostgreSQL"}[pg], func(t *testing.T) {
			ctx := t.Context()
			s := new(testBlocks)
			c, _ := remoteClient(t, pg, s)
			old := nowUTC().Add(-48 * time.Hour)
			id, seq := startWorkflow(t, ctx, c, "test", old)
			_, seq2 := startWorkflow(t, ctx, c, "test", old)
			c.archiveOffload = true
			c.retentionDryRun = true
			if _, err := c.OffloadArchives(ctx, "Workflow"); err == nil {
				t.Fatal("dry run allowed offload")
			}
			c.retentionDryRun = false
			s.failed = true
			if n, err := c.ArchiveEvents(ctx, "Workflow"); err == nil || n != 2 {
				t.Fatalf("should retain 2 local archives on upload failure: %d %v", n, err)
			}
			s.failed = false
			s.corrupt = true
			if _, err := c.OffloadArchives(ctx, "Workflow"); err == nil {
				t.Fatal("corrupt readback accepted")
			}
			if es, err := c.QueryLog(ctx, LogQuery{}); err != nil || len(es) != 2 {
				t.Fatalf("local recovery: %d %v", len(es), err)
			}
			s.corrupt = false
			if err := c.sweepRetention(ctx); err != nil {
				t.Fatal(err)
			}
			s.corrupt = true
			if _, err := c.RestoreStream(ctx, "Workflow", "test", id); err == nil {
				t.Fatal("corrupt restore accepted")
			}
			if c.ArchiveCacheStats().Bytes != 0 {
				t.Fatal("cached corrupt block")
			}
			s.corrupt = false
			var packed []byte
			if err := c.db.QueryRow(ctx, `SELECT packed FROM loom_event_archive WHERE seq=$1`, seq).Scan(&packed); err != nil {
				t.Fatal(err)
			}
			if _, err := c.payload(ctx, seq2, nil, packed); err == nil {
				t.Fatal("cross-event substitution succeeded")
			}
			if n, err := c.RestoreStream(ctx, "Workflow", "test", id); err != nil || n != 1 {
				t.Fatalf("recovery %d %v", n, err)
			}
			racingID, _ := startWorkflow(t, ctx, c, "test", old)
			s.afterPut = func() {
				if n, err := c.RestoreStream(ctx, "Workflow", "test", racingID); err != nil || n != 1 {
					t.Fatalf("concurrent restore %d: %v", n, err)
				}
			}
			if n, err := c.ArchiveEvents(ctx, "Workflow"); n != 1 || err != nil {
				t.Fatalf("raced offload %d: %v", n, err)
			}
			if n := countRows(t, ctx, c, "loom_events", "archive_state=2"); n != 2 {
				t.Fatal("offload lost concurrent restore")
			}
		})
	}
}

func TestArchiveCache(t *testing.T) {
	s := new(testBlocks)
	wait := make(chan struct{})
	s.wait = wait
	cfg := Config{Registry: retentionTestRegistry("cache"), ArchiveStore: s, ArchiveCacheBytes: 8, SQLitePath: filepath.Join(t.TempDir(), "cache.db")}
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer c.db.(*sqliteStorage).db.Close()
	add := func(b string) [32]byte {
		k := sha256.Sum256([]byte(b))
		if err := s.CreateArchive(t.Context(), blockKey(k), []byte(b)); err != nil {
			t.Fatal(err)
		}
		return k
	}
	a, b, d := add("aaaa"), add("bbbb"), add("dddd")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var wg sync.WaitGroup
	for i := range 24 {
		wg.Go(func() {
			reader := t.Context()
			if i == 0 {
				reader = ctx
			}
			got, err := c.cachedBlock(reader, a)
			if i == 0 && errors.Is(err, context.Canceled) {
				return
			}
			if err != nil || string(got) != "aaaa" {
				t.Errorf("concurrent fetch: %s %v", got, err)
			}
		})
	}
	deadline := time.Now().Add(3 * time.Second)
	for c.ArchiveCacheStats().Misses < 24 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	cancel()
	close(wait)
	wg.Wait()
	if s.reads.Load() != 1 {
		t.Fatalf("%d concurrent downloads", s.reads.Load())
	}
	for _, id := range [][32]byte{b, a, d, b} {
		if _, err := c.cachedBlock(t.Context(), id); err != nil {
			t.Fatal(err)
		}
	}
	if stats := c.ArchiveCacheStats(); stats.Evictions != 2 || stats.Bytes != 8 || stats.Downloads != 4 {
		t.Fatalf("LRU %+v", stats)
	}
	if _, err := c.cachedBlock(t.Context(), [32]byte{}); err == nil {
		t.Fatal("missing object accepted")
	}
	cfg.ArchiveCacheTTL = time.Nanosecond
	cfg.SQLitePath = filepath.Join(t.TempDir(), "ttl.db")
	tiny, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer tiny.db.(*sqliteStorage).db.Close()
	for range 2 {
		if _, err := tiny.cachedBlock(t.Context(), a); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Millisecond)
	}
	if stats := tiny.ArchiveCacheStats(); stats.Evictions != 1 || stats.Downloads != 2 {
		t.Fatalf("TTL %+v", stats)
	}
}

func BenchmarkArchiveCache(b *testing.B) {
	for _, size := range []int64{-1, 32 << 20} {
		b.Run(fmt.Sprintf("enabled=%v", size > 0), func(b *testing.B) {
			s := new(testBlocks)
			c := &Client{archiveStore: s}
			c.archiveCache.init(size, 5*time.Minute)
			data := bytes.Repeat([]byte("a"), 128<<10)
			id := sha256.Sum256(data)
			if err := s.CreateArchive(b.Context(), blockKey(id), data); err != nil {
				b.Fatal(err)
			}
			if _, err := c.cachedBlock(b.Context(), id); err != nil {
				b.Fatal(err)
			}
			s.reads.Store(0)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, err := c.cachedBlock(b.Context(), id); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(s.reads.Load())/float64(b.N), "GET/op")
		})
	}
}

func TestArchiveCacheShred(t *testing.T) {
	onlineRebuildStores(t, func(t *testing.T, c *Client, _ bool) {
		ctx := t.Context()
		id := uuid.New()
		s := new(testBlocks)
		c.archiveStore = s
		c.archiveOffload = true
		c.archiveCache.init(0, 0)
		c.reg.Aggregates[0].ArchiveDays = 1
		appendNotes(t, c, []uuid.UUID{id}, 2, map[string]any{"email": "redact@example.org"})
		if _, err := c.db.Exec(ctx, `UPDATE loom_events SET at=$1 WHERE service=$2`, nowUTC().Add(-48*time.Hour), c.reg.Service); err != nil {
			t.Fatal(err)
		}
		if n, err := c.ArchiveEvents(ctx, "Note"); err != nil || n != 2 {
			t.Fatalf("archive %d: %v", n, err)
		}
		if err := c.RebuildOnline(ctx, "Notes", nil); err != nil {
			t.Fatal(err)
		}
		if n, email := noteCount(t, c, id); n != 2 || email != "redact@example.org" {
			t.Fatal("missing pre-shred value")
		}
		if err := c.Shred(ctx, "default", id); err != nil {
			t.Fatal(err)
		}
		if err := c.RebuildOnline(ctx, "Notes", nil); err != nil {
			t.Fatal(err)
		}
		if n, email := noteCount(t, c, id); n != 2 || email != "" {
			t.Fatal("warm cache restored erased data")
		}
		if stats := c.ArchiveCacheStats(); stats.Hits < 3 || stats.Downloads != 1 {
			t.Fatalf("unexpected cache: %+v", stats)
		}
		if n, err := c.RestoreStream(ctx, "Note", "default", id); n != 2 || err != nil {
			t.Fatalf("restore: %d %v", n, err)
		}
		if err := c.RebuildOnline(ctx, "Notes", nil); err != nil {
			t.Fatal(err)
		}
		if _, email := noteCount(t, c, id); email != "" {
			t.Fatal("restore resurrected erased data")
		}
	})
}

func TestArchiveRemoteBlockBoundary(t *testing.T) {
	for _, pg := range []bool{false, true} {
		t.Run(map[bool]string{false: "SQLite", true: "PostgreSQL"}[pg], func(t *testing.T) {
			ctx := t.Context()
			s := new(testBlocks)
			c, _ := remoteClient(t, pg, s)
			old := nowUTC().Add(-48 * time.Hour)
			for range maxBlockEvents + 1 {
				startWorkflow(t, ctx, c, "test", old)
			}
			c.archiveOffload = true
			if n, err := c.ArchiveEvents(ctx, "Workflow"); n != maxBlockEvents+1 || err != nil {
				t.Fatalf("archive %d: %v", n, err)
			}
			if len(s.objects) != 2 || s.reads.Load() != 2 {
				t.Fatalf("objects=%d readbacks=%d", len(s.objects), s.reads.Load())
			}
			read := func() {
				t.Helper()
				rows, err := c.QueryLog(ctx, LogQuery{Ascending: true, Limit: 500})
				if err != nil || len(rows) != maxBlockEvents+1 {
					t.Fatalf("read %d: %v", len(rows), err)
				}
			}
			read()
			read()
			if s.reads.Load() != 4 {
				t.Fatalf("want two readbacks and two downloads, got %d", s.reads.Load())
			}
			c.ClearArchiveCache()
			if stats := c.ArchiveCacheStats(); stats.Bytes != 0 || stats.Evictions != 2 {
				t.Fatalf("clear: %+v", stats)
			}
			read()
			if s.reads.Load() != 6 {
				t.Fatalf("cold read did not recheck both objects: %d", s.reads.Load())
			}
		})
	}
}

func TestArchiveOversizeOffload(t *testing.T) {
	for _, pg := range []bool{false, true} {
		t.Run(map[bool]string{false: "SQLite", true: "PostgreSQL"}[pg], func(t *testing.T) {
			ctx := t.Context()
			store := new(testBlocks)
			c, _ := remoteClient(t, pg, store)
			old := nowUTC().Add(-48 * time.Hour)
			id, seq := startWorkflow(t, ctx, c, "ns", old)
			_, small := startWorkflow(t, ctx, c, "ns", old)
			if _, err := c.db.Exec(ctx, `UPDATE loom_events SET data=$1::jsonb WHERE global_seq=$2`, `{"detail":"keep this event in SQL"}`, seq); err != nil {
				t.Fatal(err)
			}
			if n, err := c.ArchiveEvents(ctx, "Workflow"); n != 2 || err != nil {
				t.Fatalf("archive: %d, %v", n, err)
			}
			readPacked := func(seq int64) []byte {
				t.Helper()
				var packed []byte
				if err := c.db.QueryRow(ctx, "SELECT packed FROM loom_event_archive WHERE seq=$1", seq).Scan(&packed); err != nil {
					t.Fatal(err)
				}
				return packed
			}
			original := readPacked(seq)
			// The later event fits exactly. Exercise the production queries with
			// a small packed limit so both engines can use ordinary v1 archives.
			c.maxPackedBytes = len(readPacked(small))
			store.failed = true
			if n, err := c.OffloadArchives(ctx, "Workflow"); n != 0 || err == nil || !strings.Contains(err.Error(), "write refused") {
				t.Fatalf("expected upload failure on the eligible event: %d, %v", n, err)
			}
			store.failed = false
			if n, err := c.OffloadArchives(ctx, "Workflow"); n != 1 || err != nil {
				t.Fatalf("offloading past oversized event: %d, %v", n, err)
			}
			if n, err := c.OffloadArchives(ctx, "Workflow"); n != 0 || err != nil || len(store.objects) != 1 {
				t.Fatalf("retry: %d, %v, objects=%d", n, err, len(store.objects))
			}

			// Leave the same oversize event in place for an automatic sweep
			// with new work in both this aggregate and the following one.
			other := *c.reg.Aggregates[0]
			other.Name = "Other"
			c.reg.Aggregates = append(c.reg.Aggregates, &other)
			startWorkflow(t, ctx, c, "ns", old)
			_, otherSeq := startWorkflow(t, ctx, c, "ns", old)
			if _, err := c.db.Exec(ctx, "UPDATE loom_events SET aggregate_type=$1 WHERE global_seq=$2", other.Name, otherSeq); err != nil {
				t.Fatal(err)
			}
			c.archiveOffload = true
			if err := c.sweepRetention(ctx); err != nil {
				t.Fatal(err)
			}
			preview, err := c.PreviewRetention(ctx)
			if err != nil || len(preview) != 2 {
				t.Fatalf("preview: %+v, %v", preview, err)
			}
			first, next := preview[0], preview[1]
			if first.Archived != 3 || first.Offloaded != 2 || first.OffloadOversize != 1 || first.OffloadOversizeReason == "" ||
				next.Offloaded != 1 || next.OffloadOversize != 0 || next.OffloadOversizeReason != "" {
				t.Fatalf("unexpected preview: %+v", preview)
			}
			if !bytes.Equal(readPacked(seq), original) {
				t.Fatal("oversize v1 archive changed")
			}
			c.archiveStore = nil
			want, err := eventPayload(nil, original)
			if err != nil {
				t.Fatal(err)
			}
			rows, err := c.QueryLog(ctx, LogQuery{AggregateID: id.String()})
			if err != nil || len(rows) != 1 || !bytes.Equal(rows[0].Data, want) {
				t.Fatalf("read local archive: %+v, %v", rows, err)
			}
			if n, err := c.RestoreStream(ctx, "Workflow", "ns", id); n != 1 || err != nil {
				t.Fatalf("restore: %d, %v", n, err)
			}
			preview, err = c.PreviewRetention(ctx)
			if err != nil || preview[0].OffloadOversize != 0 || preview[0].OffloadOversizeReason != "" {
				t.Fatalf("preview after restore: %+v, %v", preview, err)
			}
		})
	}
}
