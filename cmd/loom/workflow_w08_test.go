package main

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/loomtest"
	"github.com/google/uuid"
)

func TestWorkflowW08CLIAgentTimeline(t *testing.T) {
	stores := []string{"sqlite", "postgres"}
	if os.Getenv("LOOM_TEST_STORE") == "sqlite" {
		stores = []string{"sqlite"}
	}
	for _, store := range stores {
		t.Run(store, func(t *testing.T) {
			ctx := t.Context()
			cfg := loom.Config{Generation: -1, Registry: &loom.Registry{Service: "workflow"}}
			var connArgs []string
			var exec func(string, ...any) error
			date := func(at time.Time) any { return at }
			if store == "postgres" {
				cfg.DB = loomtest.Postgres(t)
				conn := cfg.DB.Config().ConnConfig
				t.Setenv("PGDATABASE", conn.Database)
				t.Setenv("PGUSER", conn.User)
				t.Setenv("PGHOST", conn.Host)
				t.Setenv("PGPORT", strconv.Itoa(int(conn.Port)))
				t.Setenv("PGPASSWORD", conn.Password)
				connArgs = []string{"--postgres"}
				exec = func(q string, args ...any) error { _, err := cfg.DB.Exec(ctx, q, args...); return err }
			} else {
				cfg.SQLitePath = loomtest.SQLitePath(t)
				connArgs = []string{"--sqlite", cfg.SQLitePath}
				db, err := sql.Open("sqlite", cfg.SQLitePath)
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				date = func(at time.Time) any { return at.UnixMicro() }
				exec = func(q string, args ...any) error { _, err := db.ExecContext(ctx, q, args...); return err }
			}
			c, err := loom.New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			if err := c.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			asked := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
			started, deadline := asked.Add(10*time.Second), asked.Add(40*time.Second)
			timing, err := json.Marshal(loom.AgentTiming{
				OverallDeadline: asked.Add(5 * time.Minute), AnswerDeadline: asked.Add(time.Minute),
				Limit: loom.AgentProgressLimit, StartedAt: &started, LastProgress: &started,
			})
			if err != nil {
				t.Fatal(err)
			}
			id := uuid.New()
			const ask = `{"operation":7,"timeouts":{"progress":30000000000,"overall":300000000000},"refs":{"private":"never print"}}`
			if err := exec(`INSERT INTO loom_agents(service,aggregate_type,namespace,aggregate_id,name,kind,ask,timing,deadline,asked_at)
				VALUES ('workflow','Item','north',$1,'build','build',$2,$3,$4,$5)`, id, ask, string(timing), date(deadline), date(asked)); err != nil {
				t.Fatal(err)
			}
			run := func(ns string) (string, error) {
				var out bytes.Buffer
				args := []string{"inspect", "--service", "workflow", "--namespace", ns, "--aggregate", "Item", "--id", id.String(), "--agent", "build"}
				err := runWorkflow(ctx, append(args, connArgs...), &out)
				return out.String(), err
			}
			before, err := run("north")
			if err != nil || !strings.Contains(before, "status=requested attempt=1 deadline=2026-12-23T12:00:40Z") ||
				!strings.Contains(before, "\noperation=7\n") ||
				!strings.Contains(before, "limit=progress_timeout overall_deadline=2026-12-23T12:05:00Z queue_age=10s") ||
				strings.Contains(before, "reason=") || strings.Contains(before, "private") {
				t.Fatalf("running view: %s err=%v", before, err)
			}
			if err := exec(`UPDATE loom_agents SET status='expired', ended_at=$1 WHERE aggregate_id=$2`, date(deadline.Add(2*time.Minute)), id); err != nil {
				t.Fatal(err)
			}
			after, err := run("north")
			if err != nil || !strings.Contains(after, "status=expired attempt=1") ||
				!strings.Contains(after, "queue_age=10s attempt_runtime=30s heartbeat_silence=30s progress_silence=30s") ||
				!strings.Contains(after, `timeout=progress_timeout reason="no product progress was recorded`) ||
				strings.Contains(after, "private") {
				t.Errorf("delayed expiry view: %s err=%v", after, err)
			}
			declared := asked.Add(time.Minute)
			setLimit := func(limit loom.AgentLimit) {
				t.Helper()
				timing, err := json.Marshal(loom.AgentTiming{
					OverallDeadline: asked.Add(5 * time.Minute), AnswerDeadline: declared,
					Limit: limit, StartedAt: &started,
				})
				if err != nil {
					t.Fatal(err)
				}
				if err := exec(`UPDATE loom_agents SET deadline=$1, timing=$2 WHERE aggregate_id=$3`, date(declared), string(timing), id); err != nil {
					t.Fatal(err)
				}
			}
			setLimit(loom.AgentDeclaredLimit)
			declaredView, err := run("north")
			if err != nil || !strings.Contains(declaredView, "limit=declared_deadline ") ||
				!strings.Contains(declaredView, `timeout=declared_deadline reason="the attempt reached its declared agent deadline`) {
				t.Errorf("stored declared deadline view: %s err=%v", declaredView, err)
			}
			// The timed limit used during development is unrecognized.
			setLimit("finalization_timeout")
			unknownView, err := run("north")
			if err != nil || !strings.Contains(unknownView, "limit=finalization_timeout ") ||
				!strings.Contains(unknownView, `timeout=finalization_timeout reason="check the provider`) {
				t.Errorf("unrecognized timed limit should be reported as stored: %s err=%v", unknownView, err)
			}
			if out, err := run("south"); out != "" || !errors.Is(err, loom.ErrWorkflowInactive) {
				t.Fatalf("read from wrong namespace: %s err=%v", out, err)
			}
			const unnumbered = `{"operation":0,"timeouts":{"overall":300000000000}}`
			if err := exec(`UPDATE loom_agents SET ask=$1 WHERE aggregate_id=$2`, unnumbered, id); err != nil {
				t.Fatal(err)
			}
			if out, err := run("north"); err != nil || strings.Contains(out, "operation=") {
				t.Fatalf("unnumbered request should keep its inspection format: %s err=%v", out, err)
			}
			t.Run("rollback", func(t *testing.T) {
				legacyDeadline := asked.Add(10 * time.Minute)
				if err := exec(`UPDATE loom_agents SET attempt=2, ask=$1, deadline=$2, status='requested', ended_at=NULL WHERE aggregate_id=$3`,
					`{"tenant":"test"}`, date(legacyDeadline), id); err != nil {
					t.Fatal(err)
				}
				out, err := run("north")
				if err != nil || !strings.Contains(out, "status=requested attempt=2 deadline=2026-12-23T12:10:00Z") ||
					strings.Contains(out, "operation=") || strings.Contains(out, "limit=") || strings.Contains(out, "queue_age=") {
					t.Fatalf("rollback attempt inspection: %s err=%v", out, err)
				}
			})
		})
	}
}
