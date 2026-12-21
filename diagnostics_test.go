package loom

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestRoadmapDiagnosticsRuntime(t *testing.T) {
	verifyBackends(t, func(t *testing.T, c *Client, store *testBlocks) {
		ctx := t.Context()
		d := c.Diagnostics(ctx)
		if d.Version != 1 || d.Readiness != "ready" || d.Migration != "current" || d.Lag == nil ||
			d.Lag.Runners != 1 || d.Lag.MaxPositions == nil || *d.Lag.MaxPositions != 0 || d.Archives.Present == nil ||
			*d.Archives.Present || d.Archives.LastPage != nil || d.Caches == nil || d.NextSteps == nil {
			t.Fatalf("fresh migrated service: %+v", d)
		}
		_, seq := startWorkflow(t, ctx, c, "private-namespace-marker", nowUTC().Add(-48*time.Hour))
		verifyExec(t, c, "INSERT INTO loom_checkpoints(service,runner,global_seq,attempts,last_error) VALUES($1,$2,0,1,$3)",
			c.reg.Service, "projection:Workflows", "private-error-marker")
		c.archiveOffload = true
		if n, err := c.ArchiveEvents(ctx, "Workflow"); n != 1 || err != nil {
			t.Fatal(n, err)
		}
		c.perf().workload("Workflow", PerfWorkload{Replays: 5, ReplayMS: 100, Events: 500})
		reads := store.reads.Load()
		w := httptest.NewRecorder()
		c.HTTPHandler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/diagnostics", nil))
		var doc DiagnosticReport
		if err := json.Unmarshal(w.Body.Bytes(), &doc); err != nil || w.Code != 200 || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatal(err, w.Code)
		}
		if strings.Contains(w.Body.String(), "private-") || strings.Contains(w.Body.String(), "Workflows") || store.reads.Load() != reads {
			t.Fatal("diagnostic disclosed private text or fetched an object")
		}
		if doc.Readiness != "attention" || doc.Lag.Failing != 1 || *doc.Lag.MaxPositions != seq || !*doc.Archives.Present ||
			doc.Archives.LastPage != nil || len(doc.Performance) != 1 || doc.Performance[0].SnapshotEvery == nil ||
			*doc.Performance[0].SnapshotEvery != 25 || doc.Performance[0].Replays != 5 {
			t.Fatal(doc)
		}
		verifyExec(t, c, "UPDATE loom_checkpoints SET attempts=0,global_seq=$1 WHERE service=$2", seq, c.reg.Service)
		if report, err := c.VerifyArchives(ctx, ArchiveVerifyPage{Limit: 1}); err != nil || report.Verified != 1 {
			t.Fatal(report, err)
		}
		d = c.Diagnostics(ctx)
		if d.Readiness != "unknown" || d.Archives.LastPage == nil || d.Archives.LastPage.Verified != 1 || d.Archives.LastPage.LastSequence != seq {
			t.Fatal(d)
		}
		verifyExec(t, c, "UPDATE loom_event_archive SET packed=$1 WHERE seq=$2", []byte{99}, seq)
		if report, err := c.VerifyArchives(ctx, ArchiveVerifyPage{}); err != nil || len(report.Failures) != 1 {
			t.Fatal(report, err)
		}
		d = c.Diagnostics(ctx)
		if d.Readiness != "attention" || d.Archives.LastPage.Checked != 1 || d.Archives.LastPage.Verified != 0 {
			t.Fatal(d)
		}
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		d = c.Diagnostics(cancelled)
		if d.Lag != nil || d.Migration != "unknown" || d.Archives.Present != nil || d.Caches == nil {
			t.Fatalf("unavailable SQL measurements: %+v", d)
		}
	})
}
