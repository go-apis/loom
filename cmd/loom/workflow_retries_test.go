package main

import (
	"bytes"
	"database/sql"
	"errors"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/loomtest"
	"github.com/google/uuid"
)

func TestWorkflowRetriesCLI(t *testing.T) {
	stores := []string{"postgres", "sqlite"}
	if os.Getenv("LOOM_TEST_STORE") == "sqlite" {
		stores = stores[1:]
	}
	for _, store := range stores {
		t.Run(store, func(t *testing.T) {
			ctx := t.Context()
			cfg := loom.Config{Generation: -1, Registry: &loom.Registry{Service: "workflow"}}
			var connArgs []string
			var exec func(string, ...any) error
			at := "'2030-01-02T03:04:05Z'"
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
				at = "1893553445000000"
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
			arm := func(ns, key, answer string) {
				t.Helper()
				record := `{"process":"ship","attempts":1,"total_attempts":2,"max_attempts":5,` + answer + `,"event":{"service":"workflow","global_seq":12,` +
					`"type":"Packed","aggregate_type":"Parcel","aggregate_id":"` + id.String() + `","namespace":"` + ns + `","data":{"private":"payload"}}}`
				if err := exec(`INSERT INTO loom_timers(service,namespace,key,command_type,command,meta,fire_at)
					VALUES ('workflow',$1,$2,'loom:retry',$3,'{}',`+at+`)`, ns, "loom:retry:process:ship/workflow:"+key, record); err != nil {
					t.Fatal(err)
				}
			}
			arm("north", "12", `"last_error":"not yet: no \u001b courier","not_yet":true`)
			arm("north", "13", `"last_error":"refused","not_yet":false`)
			arm("south", "14", `"last_error":"southern","not_yet":false`)

			run := func(action, ns string, extra ...string) (string, error) {
				t.Helper()
				var out bytes.Buffer
				args := append([]string{action, "--service", "workflow", "--namespace", ns}, connArgs...)
				err := runWorkflow(ctx, append(args, extra...), &out)
				if text := out.String(); strings.Contains(text, "payload") || strings.Contains(text, "southern") || strings.Contains(text, "\x1b") {
					t.Errorf("%s shows what it should not: %q", action, text)
				}
				return out.String(), err
			}
			const waits = `waiting process="ship" event="Packed" position=workflow:12 aggregate="Parcel" id=40000000-0000-4000-8000-000000000007 ` +
				`attempts=1 max_attempts=5 total_attempts=2 next=2030-01-02T03:04:05Z answer=`
			const first, second = waits + `not_yet reason="no \x1b courier"` + "\n", waits + `error reason="refused"` + "\n"
			want := `service="workflow" namespace="north" waiting_reactions=2 more=false` + "\n" + first + second
			if out, err := run("retries", "north"); err != nil || out != want {
				t.Errorf("%v\n%s\nwant\n%s", err, out, want)
			}
			// Parcel is no loop, and is inspected all the same.
			want = `service="workflow" namespace="north" aggregate="Parcel" id=` + id.String() + "\nloop=none\n" + first + second
			if out, err := run("inspect", "north", "--aggregate", "Parcel", "--id", id.String()); err != nil || out != want {
				t.Errorf("%v\n%s\nwant\n%s", err, out, want)
			}
			if _, err := run("inspect", "north", "--aggregate", "Parcel", "--id", uuid.NewString()); !errors.Is(err, loom.ErrWorkflowInactive) {
				t.Errorf("nothing there: %v", err)
			}
			if out, err := run("retries", "north", "--limit", "1"); err != nil || !strings.Contains(out, "more=true") ||
				!strings.Contains(out, `next_page --after "loom:retry:process:ship/workflow:12"`) || strings.Contains(out, "refused") {
				t.Errorf("the first page: %v\n%s", err, out)
			}
			if out, err := run("retries", "north", "--limit", "1", "--after", "loom:retry:process:ship/workflow:12"); err != nil || !strings.Contains(out, "more=false\n"+second) {
				t.Errorf("the second page: %v\n%s", err, out)
			}
			if out, err := run("retries", "north", "--process", "bill"); err != nil || !strings.Contains(out, "waiting_reactions=0") {
				t.Errorf("another process: %v\n%s", err, out)
			}
			for _, bad := range [][]string{{"--id", "x"}, {"--limit", "0"}, {"--limit", "1001"}, {"--agent", "x"}} {
				if _, err := run("retries", "north", bad...); err == nil {
					t.Errorf("%q was accepted", bad)
				}
			}
		})
	}
}
