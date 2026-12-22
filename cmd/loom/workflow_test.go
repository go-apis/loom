package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/graphql"
	"github.com/go-apis/loom/loomtest"
	"github.com/google/uuid"
)

func TestWorkflowW07CLIAndAuthorizedResume(t *testing.T) {
	stores := []string{"postgres", "sqlite"}
	if os.Getenv("LOOM_TEST_STORE") == "sqlite" {
		stores = []string{"sqlite"}
	}
	for _, store := range stores {
		t.Run(store, func(t *testing.T) {
			ctx := t.Context()
			cfg := loom.Config{Generation: -1, Registry: &loom.Registry{Service: "workflow"}}
			deadline := time.Now().UTC().Truncate(time.Second).Add(time.Hour)
			var storedDeadline any = deadline
			var connArgs []string
			var exec func(string, ...any) error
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
				storedDeadline = deadline.UnixMicro()
				exec = func(q string, args ...any) error { _, err := db.ExecContext(ctx, q, args...); return err }
			}
			c, err := loom.New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			if err := c.Migrate(ctx); err != nil {
				t.Fatal(err)
			}

			id := uuid.MustParse("40000000-0000-4000-8000-000000000007")
			wait, err := json.Marshal([]loom.Wait{{Name: loom.LoopParkedWait, Owner: loom.LoopParkedOwner, Deadline: deadline}})
			if err != nil {
				t.Fatal(err)
			}
			const insert = `INSERT INTO loom_loop_due(service,aggregate_type,namespace,aggregate_id,next_look,waits,failures,last_error,parked)
				VALUES ('workflow','Item',$1,$2,$3,$4,1,'private failure details',true)`
			for ns, metadata := range map[string][]byte{"north": wait, "south": []byte(`[{"name":"loom.looks-failing"}]`)} {
				if err := exec(insert, ns, id, storedDeadline, string(metadata)); err != nil {
					t.Fatal(err)
				}
			}

			run := func(action, ns string, extra ...string) string {
				t.Helper()
				var out bytes.Buffer
				args := append([]string{action, "--service", "workflow", "--namespace", ns}, connArgs...)
				if err := runWorkflow(ctx, append(args, extra...), &out); err != nil {
					t.Fatal(err)
				}
				return out.String()
			}
			detailArgs := []string{"--aggregate", "Item", "--id", id.String()}
			header := `service="workflow" namespace="north" aggregate="Item" id=` + id.String() + "\n"
			before := run("inspect", "north", detailArgs...)
			want := header + "ready=false lease=none worker=none lease_until=none failures=1 parked=true\n" +
				"next_look=" + deadline.Format(time.RFC3339) +
				` next_action=review_park wait="loom.looks-failing" owner="operators" deadline=` + deadline.Format(time.RFC3339) + "\n"
			if before != want {
				t.Fatalf("before resume:\n%s\nwant:\n%s", before, want)
			}
			if out := run("inspect", "south", detailArgs...); !strings.Contains(out, "owner=unavailable deadline=unavailable") {
				t.Fatalf("legacy metadata: %s", out)
			}
			if out := run("status", "north"); !strings.Contains(out, "instances=1 ready=0 leased=0 expired_leases=0 failing=1 parked=1") ||
				!strings.Contains(out, "next_action=review_park") || strings.Contains(out, "south") || strings.Contains(out, "private") {
				t.Fatalf("scoped CLI backlog: %s", out)
			}

			// The application mounts a scoped read and grants its own role
			// for resume through the existing GraphQL authorization model.
			fieldArgs := map[string]string{"namespace": "Namespace!", "id": "UUID!"}
			h, err := graphql.New(graphql.Config{
				Services: []*loom.Client{c}, Status: true,
				Fields: []graphql.Field{
					{On: "Query", Name: "itemWorkflow", Returns: "Map", Args: fieldArgs,
						Resolve: func(ctx context.Context, args map[string]any) (any, error) {
							ns, target, err := w07Target(args)
							if err != nil {
								return nil, err
							}
							due, ok, err := c.LoopDue(ctx, "Item", ns, target)
							if err != nil || !ok {
								return nil, err
							}
							return map[string]any{"parked": due.Parked, "nextAction": due.NextAction.Kind}, nil
						}},
					{On: "Mutation", Name: "resumeItem", Returns: "Boolean", Args: fieldArgs, Roles: []string{"release-coordinator"},
						Resolve: func(ctx context.Context, args map[string]any) (any, error) {
							ns, target, err := w07Target(args)
							if err != nil {
								return nil, err
							}
							return true, c.EndWait(ctx, "Item", ns, target, loom.LoopParkedWait)
						}},
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			gateway, ok := graphql.AsExecutor(h)
			if !ok {
				t.Fatal("gateway has no executor")
			}
			viewer := graphql.Access{Namespaces: []string{"north"}}
			ordinaryWriter := graphql.Access{Namespaces: viewer.Namespaces, Mutate: true}
			operator := graphql.Access{Namespaces: viewer.Namespaces, Mutate: true, Roles: map[string]string{"north": "release-coordinator"}}
			const query = `query($ns: Namespace!, $id: UUID!) { itemWorkflow(namespace: $ns, id: $id) }`
			const resume = `mutation($ns: Namespace!, $id: UUID!) { resumeItem(namespace: $ns, id: $id) }`
			read := gateway.Exec(graphql.WithAccess(ctx, viewer), query, map[string]any{"ns": "north", "id": id.String()})
			if got, ok := read.Data["itemWorkflow"].(map[string]any); len(read.Errors) != 0 || !ok || got["parked"] != true {
				t.Fatalf("tenant read: %+v", read)
			}
			for _, denied := range []struct {
				access graphql.Access
				doc    string
				ns     string
			}{
				{viewer, query, "south"}, {viewer, query, "*"}, {viewer, "{ serviceStatus { service } }", "north"},
				{viewer, resume, "north"}, {ordinaryWriter, resume, "north"}, {operator, resume, "south"},
			} {
				res := gateway.Exec(graphql.WithAccess(ctx, denied.access), denied.doc, map[string]any{"ns": denied.ns, "id": id.String()})
				if len(res.Errors) == 0 || !strings.Contains(res.Errors[0], "access denied") {
					t.Fatalf("authorization for %q in %q: %+v", denied.doc, denied.ns, res)
				}
			}
			if out := run("inspect", "north", detailArgs...); out != before {
				t.Fatalf("denied resume changed the workflow: %s", out)
			}
			res := gateway.Exec(graphql.WithAccess(ctx, operator), resume, map[string]any{"ns": "north", "id": id.String()})
			if len(res.Errors) != 0 || res.Data["resumeItem"] != true {
				t.Fatalf("authorized resume: %+v", res)
			}
			after := run("inspect", "north", detailArgs...)
			if !strings.HasPrefix(after, header+"ready=true lease=none worker=none lease_until=none failures=0 parked=false\n") ||
				!strings.Contains(after, "next_action=run_look wait=unavailable owner=unavailable deadline=unavailable") {
				t.Fatalf("after resume: %s", after)
			}
			if out := run("status", "north"); !strings.Contains(out, "instances=1 ready=1 leased=0 expired_leases=0 failing=0 parked=0") ||
				!strings.Contains(out, "oldest_due") || !strings.Contains(out, "oldest_ready") {
				t.Fatalf("resumed backlog: %s", out)
			}
			if out := run("inspect", "south", detailArgs...); !strings.Contains(out, "failures=1 parked=true") {
				t.Fatalf("resume changed another tenant: %s", out)
			}
			t.Logf("before:\n%safter:\n%s", before, after)

			const failure = `{"class":"capacity","code":"private-provider-code","remedy":"private remedy","owner":"report-team"}`
			if err := exec(`UPDATE loom_loop_due SET workflow_failure=$1, workflow_retry_at=$2, failures=1
				WHERE namespace='north'`, failure, storedDeadline); err != nil {
				t.Fatal(err)
			}
			if out := run("inspect", "north", detailArgs...); !strings.Contains(out, "next_action=retry_look") ||
				!strings.Contains(out, "owner=\"report-team\" deadline="+deadline.Format(time.RFC3339)) ||
				!strings.Contains(out, "reason=capacity") || strings.Contains(out, "private") {
				t.Errorf("classified retry CLI: %s", out)
			}
			handoff, err := json.Marshal(loom.HandoffContention{
				Attempts: loom.HandoffContentionLimit, Owner: "operators", Deadline: deadline,
				Target: loom.ChildRef{Aggregate: "private-target", Namespace: "south", ID: uuid.New()},
				Reason: "private row-lock details",
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := exec(`UPDATE loom_loop_due SET workflow_failure=NULL, workflow_retry_at=NULL, failures=0,
				leased_until=$1, handoff_contention=$2 WHERE namespace='north'`, storedDeadline, string(handoff)); err != nil {
				t.Fatal(err)
			}
			if out := run("inspect", "north", detailArgs...); !strings.Contains(out, "lease=none worker=none lease_until=none") ||
				!strings.Contains(out, "next_action=probe_handoff") || !strings.Contains(out, "reason=lock_contention") ||
				!strings.Contains(out, "owner=\"operators\" deadline="+deadline.Format(time.RFC3339)) ||
				strings.Contains(out, "private") || strings.Contains(out, "south") {
				t.Errorf("handoff pacing CLI: %s", out)
			}

			var out bytes.Buffer
			if err := exec(`UPDATE loom_loop_due SET waits='{"private":"corrupt metadata"}' WHERE namespace='north'`); err != nil {
				t.Fatal(err)
			}
			malformed := append([]string{"inspect", "--service", "workflow", "--namespace", "north"}, connArgs...)
			if err := runWorkflow(ctx, append(malformed, detailArgs...), &out); !errors.Is(err, errWorkflowRead) || out.Len() != 0 {
				t.Fatalf("malformed report: stdout=%q err=%v", out.String(), err)
			}
			missing := append([]string{"inspect", "--service", "workflow", "--namespace", "missing"}, connArgs...)
			if err := runWorkflow(ctx, append(missing, detailArgs...), &out); !errors.Is(err, loom.ErrWorkflowInactive) ||
				!strings.Contains(err.Error(), "Outcome unavailable") || out.Len() != 0 {
				t.Fatalf("missing workflow: stdout=%q err=%v", out.String(), err)
			}
		})
	}
}

func w07Target(args map[string]any) (string, uuid.UUID, error) {
	ns, _ := args["namespace"].(string)
	rawID, _ := args["id"].(string)
	id, err := uuid.Parse(rawID)
	if ns == "" || ns == "*" || err != nil || id == uuid.Nil {
		return "", uuid.Nil, errors.New("an exact workflow target is required")
	}
	return ns, id, nil
}

func TestWorkflowW07SQLiteCLIReadOnly(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing.db")
	args := []string{"status", "--service", "workflow", "--namespace", "north", "--sqlite", path}
	var out bytes.Buffer
	if err := runWorkflow(t.Context(), args, &out); err == nil || out.Len() != 0 {
		t.Fatalf("missing database: stdout=%q err=%v", out.String(), err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("inspecting a missing store created it: %v", err)
	}
	for _, args := range [][]string{
		{"status", "--service", "workflow", "--sqlite", path},
		{"status", "--service", "workflow", "--namespace", "*", "--sqlite", path},
		append(append([]string{}, args...), "--postgres"),
		{"inspect", "--service", "workflow", "--namespace", "north", "--sqlite", path, "--aggregate", "Item", "--id", "invalid"},
	} {
		if err := runWorkflow(t.Context(), args, &out); err == nil || out.Len() != 0 {
			t.Fatalf("invalid scope/flags: stdout=%q err=%v", out.String(), err)
		}
	}
	if err := runWorkflow(t.Context(), []string{"--help"}, &out); err != nil || !strings.Contains(out.String(), "workflow inspect") {
		t.Fatalf("help: stdout=%q err=%v", out.String(), err)
	}
}
