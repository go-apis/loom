package loom

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func TestRoadmapVerifyLocalIdentity(t *testing.T) {
	verifyBackends(t, func(t *testing.T, c *Client, _ *testBlocks) {
		ctx := t.Context()
		old := nowUTC().Add(-48 * time.Hour)
		_, a := startWorkflow(t, ctx, c, "ns", old)
		_, b := startWorkflow(t, ctx, c, "ns", old)
		if n, err := c.ArchiveEvents(ctx, "Workflow"); err != nil || n != 2 {
			t.Fatalf("archive %d: %v", n, err)
		}
		if bytes.Equal(verifyPacked(t, c, a), verifyPacked(t, c, b)) {
			t.Fatal("different events with identical JSON have interchangeable local archives")
		}
	})
}

func verifyBackends(t *testing.T, f func(*testing.T, *Client, *testBlocks)) {
	t.Helper()
	for _, pg := range []bool{false, true} {
		t.Run(map[bool]string{false: "SQLite", true: "PostgreSQL"}[pg], func(t *testing.T) {
			store := new(testBlocks)
			c, _ := remoteClient(t, pg, store)
			f(t, c, store)
		})
	}
}

func verifyExec(t *testing.T, c *Client, sql string, args ...any) {
	t.Helper()
	if _, err := c.db.Exec(t.Context(), sql, args...); err != nil {
		t.Fatal(err)
	}
}

func verifyPacked(t *testing.T, c *Client, seq int64) []byte {
	t.Helper()
	var b []byte
	if err := c.db.QueryRow(t.Context(), "SELECT packed FROM loom_event_archive WHERE seq=$1", seq).Scan(&b); err != nil {
		t.Fatal(err)
	}
	return b
}

func TestRoadmapVerifyLocalPages(t *testing.T) {
	verifyBackends(t, func(t *testing.T, c *Client, _ *testBlocks) {
		ctx := t.Context()
		old := nowUTC().Add(-48 * time.Hour)
		id, a := startWorkflow(t, ctx, c, "ns", old)
		_, b := startWorkflow(t, ctx, c, "other", old)
		_, d := startWorkflow(t, ctx, c, "ns", old)
		startWorkflow(t, ctx, c, "ns", nowUTC())
		if n, err := c.ArchiveEvents(ctx, "Workflow"); n != 3 || err != nil {
			t.Fatal(n, err)
		}
		first := verifyPacked(t, c, a)
		report, err := c.VerifyArchives(ctx, ArchiveVerifyPage{Limit: 1})
		if err != nil || report.Checked != 1 || report.Verified != 1 || report.Local != 1 || report.LastSequence != a || report.StoredBytes != int64(len(first)) || report.RawBytes != 2 || report.BlockBytes != 0 {
			t.Fatal(report, err)
		}
		verifyExec(t, c, "UPDATE loom_event_archive SET packed=$1 WHERE seq=$2", first, b)
		verifyExec(t, c, "DELETE FROM loom_event_archive WHERE seq=$1", d)
		report, err = c.VerifyArchives(ctx, ArchiveVerifyPage{After: a, Limit: 2})
		want := []ArchiveFailure{{b, "identity"}, {d, "missing_archive"}}
		if err != nil || report.Checked != 2 || report.Verified != 0 || report.LastSequence != d || !reflect.DeepEqual(report.Failures, want) {
			t.Fatal(report, err)
		}
		report, err = c.VerifyArchives(ctx, ArchiveVerifyPage{After: d})
		if err != nil || report.Checked != 0 || report.LastSequence != d {
			t.Fatal(report, err)
		}
		report, err = c.RehearseRestoreStream(ctx, "Workflow", "other", id, ArchiveVerifyPage{})
		if err != nil || report.Checked != 0 {
			t.Fatal(report, err)
		}
		rehearse := func(want string) {
			t.Helper()
			report, err := c.RehearseRestoreStream(ctx, "Workflow", "ns", id, ArchiveVerifyPage{})
			if err != nil || report.Checked != 1 || report.LastSequence != a {
				t.Fatal(report, err)
			}
			if want == "" {
				if report.Verified != 1 || len(report.Failures) != 0 {
					t.Fatal(report)
				}
			} else if !reflect.DeepEqual(report.Failures, []ArchiveFailure{{a, want}}) {
				t.Fatal(report)
			}
		}
		rehearse("")
		// Changing the owning service (with the same seq and valid bytes)
		// must not turn a wrong-service archive into a successful rehearsal.
		verifyExec(t, c, "UPDATE loom_events SET service=$1 WHERE global_seq=$2", "other-service", a)
		c.reg.Service = "other-service"
		rehearse("identity")
		corrupt := bytes.Clone(first)
		corrupt[9] ^= 1
		verifyExec(t, c, "UPDATE loom_event_archive SET packed=$1 WHERE seq=$2", corrupt, a)
		rehearse("invalid_payload")
		for _, tc := range []struct{ raw, reason string }{{"{}", "legacy_identity_unverified"}, {"{!", "invalid_json"}} {
			b, err := packEvent([]byte(tc.raw))
			if err != nil {
				t.Fatal(err)
			}
			verifyExec(t, c, "UPDATE loom_event_archive SET packed=$1 WHERE seq=$2", b, a)
			rehearse(tc.reason)
		}
		for _, page := range []ArchiveVerifyPage{{After: -1}, {Limit: -1}, {Limit: 251}} {
			if _, err := c.VerifyArchives(ctx, page); err == nil {
				t.Fatal("accepted invalid page", page)
			}
		}
	})
}

func TestRoadmapVerifyColdRemote(t *testing.T) {
	verifyBackends(t, func(t *testing.T, c *Client, store *testBlocks) {
		ctx := t.Context()
		id, a := startWorkflow(t, ctx, c, "ns", nowUTC().Add(-48*time.Hour))
		appendRestoreVersions(t, c, "ns", id, 2, 2, nowUTC().Add(-48*time.Hour))
		_, outside := startWorkflow(t, ctx, c, "outside", nowUTC().Add(-48*time.Hour))
		c.archiveOffload = true
		if n, err := c.ArchiveEvents(ctx, "Workflow"); n != 3 || err != nil {
			t.Fatal(n, err)
		}
		disk, err := openArchiveDisk(ArchiveDiskConfig{Dir: filepath.Join(t.TempDir(), "disk"), MaxBytes: 1 << 20}, store)
		if err != nil {
			t.Fatal(err)
		}
		c.archiveDisk = disk
		empty := c.CacheStats()
		if report, err := c.VerifyArchives(ctx, ArchiveVerifyPage{}); err != nil || report.Verified != 3 || c.CacheStats() != empty {
			t.Fatal("successful verification filled a shared cache", report, err)
		}
		if rows, err := c.QueryLog(ctx, LogQuery{}); err != nil || len(rows) != 3 {
			t.Fatal(len(rows), err)
		}
		before := c.CacheStats()
		if before.Disk.Bytes == 0 || before.Archives.Bytes == 0 {
			t.Fatal("caches not primed")
		}
		first := verifyPacked(t, c, a)
		ref, err := decodeArchiveRef(first)
		if err != nil {
			t.Fatal(err)
		}
		key := blockKey(ref.Digest)
		block := bytes.Clone(store.objects[key])
		var b int64
		if err := c.db.QueryRow(ctx, "SELECT global_seq FROM loom_events WHERE aggregate_id=$1 AND version=2", id).Scan(&b); err != nil {
			t.Fatal(err)
		}
		second := verifyPacked(t, c, b)
		run := func(want ...ArchiveFailure) ArchiveVerification {
			t.Helper()
			report, err := c.RehearseRestoreStream(ctx, "Workflow", "ns", id, ArchiveVerifyPage{})
			if err != nil || report.Checked != 2 || report.Remote != 2 || report.LastSequence != b || report.Verified != 2-len(want) || !reflect.DeepEqual(report.Failures, want) {
				t.Fatal(report, err)
			}
			if c.CacheStats() != before {
				t.Fatal("cold read changed cache statistics")
			}
			return report
		}
		reads := store.reads.Load()
		p := run()
		if store.reads.Load() != reads+1 || p.BlockBytes != int64(len(block)) || p.StoredBytes != int64(len(first)+len(second)) || p.RawBytes <= 2 {
			t.Fatal(p, store.reads.Load())
		}
		if n := countRows(t, ctx, c, "loom_events", "archive_state=1"); n != 3 {
			t.Fatal("rehearsal changed archive state")
		}
		if !bytes.Equal(first, verifyPacked(t, c, a)) || !bytes.Equal(second, verifyPacked(t, c, b)) || len(store.objects) != 1 || !bytes.Equal(block, store.objects[key]) {
			t.Fatal("rehearsal changed references or block")
		}
		delete(store.objects, key)
		run(ArchiveFailure{a, "block_unavailable"}, ArchiveFailure{b, "block_unavailable"})
		store.objects[key] = []byte("secret-payload-canary")
		run(ArchiveFailure{a, "block_checksum"}, ArchiveFailure{b, "block_checksum"})
		reads = store.reads.Load()
		if rows, err := c.QueryLog(ctx, LogQuery{}); err != nil || len(rows) != 3 || store.reads.Load() != reads {
			t.Fatal("failed verification disturbed normal warm reads", len(rows), err)
		}
		before = c.CacheStats()
		store.objects[key] = block
		verifyExec(t, c, "UPDATE loom_event_archive SET packed=$1 WHERE seq=$2", first, b)
		run(ArchiveFailure{b, "authentication"})
		ref.Offset = ^uint32(0)
		bad, err := binary.Append(nil, binary.BigEndian, ref)
		if err != nil {
			t.Fatal(err)
		}
		verifyExec(t, c, "UPDATE loom_event_archive SET packed=$1 WHERE seq=$2", bad, b)
		run(ArchiveFailure{b, "invalid_reference"})
		verifyExec(t, c, "UPDATE loom_event_archive SET packed=$1 WHERE seq=$2", second, b)
		verifyExec(t, c, "UPDATE loom_events SET service=$1 WHERE global_seq<$2", "wrong", outside)
		c.reg.Service = "wrong"
		run(ArchiveFailure{a, "authentication"}, ArchiveFailure{b, "authentication"})
		c.archiveStore = nil
		run(ArchiveFailure{a, "store_unconfigured"}, ArchiveFailure{b, "store_unconfigured"})
	})
}

func TestRoadmapVerifyCancellation(t *testing.T) {
	verifyBackends(t, func(t *testing.T, c *Client, store *testBlocks) {
		ctx := t.Context()
		old := nowUTC().Add(-48 * time.Hour)
		_, first := startWorkflow(t, ctx, c, "ns", old)
		if _, err := c.ArchiveEvents(ctx, "Workflow"); err != nil {
			t.Fatal(err)
		}
		local := verifyPacked(t, c, first)
		_, second := startWorkflow(t, ctx, c, "ns", old)
		c.archiveOffload = true
		if _, err := c.ArchiveEvents(ctx, "Workflow"); err != nil {
			t.Fatal(err)
		}
		verifyExec(t, c, "UPDATE loom_event_archive SET packed=$1 WHERE seq=$2", local, first)
		ref, err := decodeArchiveRef(verifyPacked(t, c, second))
		if err != nil {
			t.Fatal(err)
		}
		gate := &restoreGate{testBlocks: store, key: blockKey(ref.Digest), entered: make(chan struct{}), release: make(chan struct{})}
		c.archiveStore = gate
		check, cancel := context.WithCancel(ctx)
		defer cancel()
		type outcome struct {
			report ArchiveVerification
			err    error
		}
		done := make(chan outcome, 1)
		go func() {
			report, err := c.VerifyArchives(check, ArchiveVerifyPage{})
			done <- outcome{report, err}
		}()
		select {
		case <-gate.entered:
		case <-time.After(3 * time.Second):
			t.Fatal("never reached object read")
		}
		if c.pool != nil {
			if c.pool.Stat().AcquiredConns() != 0 {
				t.Fatal("holding PostgreSQL connection during read")
			}
		} else if c.db.(*sqliteStorage).db.Stats().InUse != 0 {
			t.Fatal("holding SQLite connection during read")
		}
		cancel()
		select {
		case got := <-done:
			if !errors.Is(got.err, context.Canceled) || got.report.Checked != 1 || got.report.Verified != 1 || got.report.LastSequence != first || len(got.report.Failures) != 0 {
				t.Fatal(got)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("did not cancel")
		}
	})
}

func TestRoadmapVerifyAuthenticatedPayload(t *testing.T) {
	verifyBackends(t, func(t *testing.T, c *Client, store *testBlocks) {
		ctx := t.Context()
		_, seq := startWorkflow(t, ctx, c, "ns", nowUTC().Add(-48*time.Hour))
		c.archiveOffload = true
		if n, err := c.ArchiveEvents(ctx, "Workflow"); n != 1 || err != nil {
			t.Fatal(n, err)
		}
		ref, err := decodeArchiveRef(verifyPacked(t, c, seq))
		if err != nil {
			t.Fatal(err)
		}
		aead, err := ref.aead()
		if err != nil {
			t.Fatal(err)
		}
		// Simulate encrypted archives created by an older writer. A correct
		// outer digest and GCM tag do not guarantee a readable inner event.
		for _, tc := range []struct {
			name, raw, reason string
			breakChecksum     bool
		}{
			{"healthy legacy remote", "{}", "", false},
			{"invalid JSON", "x!", "invalid_json", false},
			{"invalid UTF-8", "\"\xff\"", "invalid_json", false},
			{"bad inner checksum", "{}", "invalid_payload", true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				packed, err := packEvent([]byte(tc.raw))
				if err != nil {
					t.Fatal(err)
				}
				if tc.breakChecksum {
					packed[9] ^= 1
				}
				block := aead.Seal(nil, nil, packed, c.archiveAAD(seq))
				ref.Digest = sha256.Sum256(block)
				ref.Length = uint32(len(block))
				store.objects[blockKey(ref.Digest)] = block
				b, err := binary.Append(nil, binary.BigEndian, ref)
				if err != nil {
					t.Fatal(err)
				}
				verifyExec(t, c, "UPDATE loom_event_archive SET packed=$1, raw_bytes=$2 WHERE seq=$3", b, len(tc.raw), seq)
				report, err := c.VerifyArchives(ctx, ArchiveVerifyPage{})
				if err != nil || report.Checked != 1 || report.BlockBytes != int64(len(block)) {
					t.Fatal(report, err)
				}
				if tc.reason == "" {
					if report.Verified != 1 || report.RawBytes != int64(len(tc.raw)) {
						t.Fatal(report)
					}
				} else if !reflect.DeepEqual(report.Failures, []ArchiveFailure{{seq, tc.reason}}) {
					t.Fatal(report)
				}
			})
		}
	})
}
