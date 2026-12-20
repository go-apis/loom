package loom

import (
	"bytes"
	"crypto/ed25519"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestRetentionPreservesHistory(t *testing.T) {
	for _, pg := range []bool{false, true} {
		t.Run(map[bool]string{false: "SQLite", true: "Postgres"}[pg], func(t *testing.T) {
			ctx := t.Context()
			c := featureClient(t, pg, retentionTestRegistry("test"))
			c.retention = time.Hour
			id, seq := startWorkflow(t, ctx, c, "default", time.Now().Add(-24*time.Hour))
			addInstanceRows(t, ctx, c, "default", id, seq)
			endLook(t, ctx, c, "default", id)
			if err := c.sweepRetention(ctx); err != nil {
				t.Fatal(err)
			}
			es, err := c.readLog(ctx, c.db, 0, 10)
			if err != nil || len(es) != 1 || es[0].GlobalSeq != seq {
				t.Fatalf("history after sweep: %v, %v", es, err)
			}
			if n := countRows(t, ctx, c, "loom_effects", "service='test'"); n != 1 {
				t.Fatal("lost effects journal")
			}
		})
	}
}

func TestArchiveLifecycle(t *testing.T) {
	for _, pg := range []bool{false, true} {
		t.Run(map[bool]string{false: "SQLite", true: "Postgres"}[pg], func(t *testing.T) {
			ctx := t.Context()
			reg := retentionTestRegistry("archive-test")
			a := reg.Aggregates[0]
			a.Look = nil
			a.ArchiveDays = 7
			c := featureClient(t, pg, reg)
			id, seq := startWorkflow(t, ctx, c, "default", time.Now().Add(-30*24*time.Hour))
			startWorkflow(t, ctx, c, "default", time.Now())
			raw := `{"detail":"` + strings.Repeat("sample audit record ", 600) + `"}`
			if _, err := c.db.Exec(ctx, `UPDATE loom_events SET data=$1::jsonb WHERE global_seq=$2`, raw, seq); err != nil {
				t.Fatal(err)
			}
			preview := func() RetentionPreview {
				t.Helper()
				p, err := c.PreviewRetention(ctx)
				if err != nil || len(p) != 1 {
					t.Fatalf("preview %v: %v", p, err)
				}
				return p[0]
			}
			p := preview()
			if p.Hot != 2 || p.Eligible != 1 || p.EligibleBytes < 12000 || p.LastDay != 1 || p.Oldest == nil {
				t.Fatalf("bad preview: %+v", p)
			}
			if n := countRows(t, ctx, c, "loom_event_archive", "1=1"); n != 0 {
				t.Fatal("dry run wrote rows")
			}
			log := func() []byte {
				t.Helper()
				es, err := c.QueryLog(ctx, LogQuery{Ascending: true})
				if err != nil || len(es) < 1 {
					t.Fatalf("log %v: %v", es, err)
				}
				return es[0].Data
			}
			original := log()
			if n, err := c.ArchiveEvents(ctx, "Workflow"); n != 1 || err != nil {
				t.Fatalf("archive %d: %v", n, err)
			}
			if err := c.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			p = preview()
			t.Logf("archived %d bytes in %d bytes; hot=%d archived=%d eligible=%d", len(original), p.ArchiveBytes, p.Hot, p.Archived, p.Eligible)
			if p.ArchiveBytes >= int64(len(original)) || p.ArchiveBytes == 0 || p.Archived != 1 || p.Eligible != 0 || p.Hot != 1 || !bytes.Equal(log(), original) {
				t.Fatalf("after archive: %+v", p)
			}
			if _, v, err := c.Load(ctx, "Workflow", "default", id); v != 1 || err != nil {
				t.Fatalf("load %d: %v", v, err)
			}
			pub, priv, err := ed25519.GenerateKey(nil)
			if err != nil {
				t.Fatal(err)
			}
			var buf bytes.Buffer
			if _, err := c.ExportEvents(ctx, &buf, ExportOptions{Signer: Ed25519Signer("test", priv)}); err != nil {
				t.Fatal(err)
			}
			if _, err := VerifyExport(&buf, Ed25519Verifier(pub), nil); err != nil {
				t.Fatal(err)
			}
			if fork, err := c.ForkStream(ctx, ForkOptions{Aggregate: "Workflow", Namespace: "default", ID: id, ToNamespace: "copy"}); err != nil || fork.Events != 1 {
				t.Fatalf("fork: %v %v", fork, err)
			}
			if n, err := c.RestoreStream(ctx, "Workflow", "copy", id); err != nil || n != 0 {
				t.Fatalf("wrong namespace restore %d: %v", n, err)
			}
			if n, err := c.RestoreStream(ctx, "Workflow", "default", id); err != nil || n != 1 {
				t.Fatalf("restore %d: %v", n, err)
			}
			if err := c.sweepRetention(ctx); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(log(), original) || preview().Pinned != 1 {
				t.Fatal("restored data not preserved")
			}
		})
	}
}

func TestArchiveIntegrity(t *testing.T) {
	for _, pg := range []bool{false, true} {
		t.Run(map[bool]string{false: "SQLite", true: "Postgres"}[pg], func(t *testing.T) {
			ctx := t.Context()
			c := featureClient(t, pg, retentionTestRegistry("integrity"))
			c.retention = time.Hour
			old := nowUTC().Add(-2 * time.Hour)
			id, seq := startWorkflow(t, ctx, c, "default", old)
			endLook(t, ctx, c, "default", id)
			startWorkflow(t, ctx, c, "default", old)
			if err := c.sweepRetention(ctx); err != nil {
				t.Fatal(err)
			}
			if n := countRows(t, ctx, c, "loom_event_archive", "1=1"); n != 1 {
				t.Fatal("wrong archive count")
			}
			if _, err := c.db.Exec(ctx, `UPDATE loom_event_archive SET packed=$1 WHERE seq=$2`, []byte{1, 2}, seq); err != nil {
				t.Fatal(err)
			}
			if _, err := c.RestoreStream(ctx, "Workflow", "default", id); err == nil {
				t.Fatal("restored damaged archive")
			}
			if _, err := c.QueryLog(ctx, LogQuery{}); err == nil {
				t.Fatal("silently read damaged archive")
			}
			if n := countRows(t, ctx, c, "loom_events", "archive_state=1"); n != 1 {
				t.Fatal("failed restore changed archive state")
			}
			if _, err := c.db.Exec(ctx, `DELETE FROM loom_events WHERE global_seq=$1`, seq); err != nil {
				t.Fatal(err)
			}
			if n := countRows(t, ctx, c, "loom_event_archive", "1=1"); n != 0 {
				t.Fatal("orphan archive")
			}
		})
	}
}

func TestRetentionHTTP(t *testing.T) {
	ctx := t.Context()
	reg := retentionTestRegistry("retention-demo")
	reg.Aggregates[0].ArchiveDays = 3
	c := featureClient(t, false, reg)
	id, _ := startWorkflow(t, ctx, c, "default", nowUTC().Add(-100*time.Hour))
	endLook(t, ctx, c, "default", id)
	h := c.HTTPHandler()
	call := func(method, path, body string, want int) string {
		t.Helper()
		r := httptest.NewRecorder()
		h.ServeHTTP(r, httptest.NewRequest(method, "/retention"+path, strings.NewReader(body)))
		if r.Code != want {
			t.Fatalf("%s: %d %s", path, r.Code, r.Body)
		}
		return r.Body.String()
	}
	confirm := fmt.Sprintf(`{"aggregate":"Workflow","namespace":"default","id":"%s","confirm":"retention-demo"}`, id)
	c.retentionDryRun = true
	if s := call("GET", "", "", 200); !strings.Contains(s, `"eligible":1`) || !strings.Contains(s, `"dry_run":true`) || c.hasRetention() {
		t.Fatalf("dry run: %s", s)
	}
	call("POST", "/archive", confirm, 422)
	call("POST", "/restore", confirm, 422)
	c.retentionDryRun = false
	call("POST", "/archive", `{"aggregate":"Workflow","confirm":"other"}`, 400)
	for _, action := range []string{"archive", "restore"} {
		if text := call("POST", "/"+action, confirm, 200); !strings.Contains(text, `"events":1`) {
			t.Fatalf("%s: %s", action, text)
		}
	}
}

func TestArchiveConcurrentReads(t *testing.T) {
	for _, pg := range []bool{false, true} {
		t.Run(map[bool]string{false: "SQLite", true: "Postgres"}[pg], func(t *testing.T) {
			ctx := t.Context()
			c := featureClient(t, pg, retentionTestRegistry("race"))
			c.retention = time.Hour
			for i := 0; i < 24; i++ {
				id, _ := startWorkflow(t, ctx, c, "default", nowUTC().Add(-24*time.Hour))
				endLook(t, ctx, c, "default", id)
			}
			workers := make(chan error, 2)
			for range 2 {
				go func() { workers <- c.sweepRetention(ctx) }()
			}
			for range 20 {
				rows, err := c.QueryLog(ctx, LogQuery{})
				if err != nil || len(rows) != 24 {
					t.Fatalf("concurrent read: %d rows, %v", len(rows), err)
				}
				for _, e := range rows {
					if string(e.Data) != "{}" {
						t.Fatalf("partial payload: %s", e.Data)
					}
				}
			}
			for range 2 {
				if err := <-workers; err != nil {
					t.Fatal(err)
				}
			}
			if n := countRows(t, ctx, c, "loom_event_archive", "1=1"); n != 24 {
				t.Fatalf("archived %d instead of 24", n)
			}
		})
	}
}
