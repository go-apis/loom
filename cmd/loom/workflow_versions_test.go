package main

import (
	"bytes"
	"database/sql"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/loomtest"
	"github.com/google/uuid"
)

func TestWorkflowVersionsCLI(t *testing.T) {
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
				exec = func(q string, args ...any) error { _, err := db.ExecContext(ctx, q, args...); return err }
			}
			c, err := loom.New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			if err := c.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			run := func(args ...string) (string, error) {
				var out bytes.Buffer
				err := runWorkflow(ctx, append(append([]string{args[0], "--service", "workflow"}, connArgs...), args[1:]...), &out)
				return out.String(), err
			}
			if out, err := run("versions"); err != nil || out != "service=\"workflow\" open=0 held=0\n" {
				t.Errorf("an empty store: %q, %v", out, err)
			}

			held := uuid.MustParse("40000000-0000-4000-8000-000000000007")
			const failure = `{"class":"dependency","code":"no_workflow_handler","remedy":"deploy it","owner":"operators"}`
			const hold = `{"since":"2030-01-02T03:04:05Z","carries":[1],"before":{}}`
			const waits = `[{"name":"loom.looks-failing","owner":"operators","deadline":"2030-01-03T03:04:05Z"}]`
			for _, row := range []struct {
				service, ns string
				id          uuid.UUID
				version     any
				parked      bool
				failure     any
				hold        any
				waits       string
			}{
				{"workflow", "north", uuid.New(), nil, false, nil, nil, "[]"},
				{"workflow", "south", uuid.New(), 1, false, nil, nil, "[]"},
				{"workflow", "north", held, 2, true, failure, hold, waits},
				{"other", "north", uuid.New(), 3, false, nil, nil, "[]"},
			} {
				if err := exec(`INSERT INTO loom_loop_due (service, aggregate_type, namespace, aggregate_id, next_look, waits, parked, workflow_failure, definition_version, version_hold)
					VALUES ($1,'Item',$2,$3,CURRENT_TIMESTAMP,$4,$5,$6,$7,$8)`, row.service, row.ns, row.id.String(), row.waits, row.parked, row.failure, row.version, row.hold); err != nil {
					t.Fatal(err)
				}
			}
			for i, version := range []int{1, 1, 2} {
				if err := exec(`INSERT INTO loom_delivery_versions (service, process, event_key, version, began_at) VALUES ('workflow','ship',$1,$2,CURRENT_TIMESTAMP)`, "workflow:"+strconv.Itoa(i), version); err != nil {
					t.Fatal(err)
				}
			}
			want := `service="workflow" open=6 held=1` + "\n" +
				`delivery name="ship" version=1 open=2` + "\n" + `delivery name="ship" version=2 open=1` + "\n" +
				`loop name="Item" version=1 open=2 held=0` + "\n" + `loop name="Item" version=2 open=1 held=1` + "\n"
			if out, err := run("versions"); err != nil || out != want {
				t.Errorf("%v\n%s\nwant\n%s", err, out, want)
			}
			out, err := run("inspect", "--namespace", "north", "--aggregate", "Item", "--id", held.String())
			if want := `next_action=resolve_version wait="loom.looks-failing" owner="operators" deadline=2030-01-03T03:04:05Z reason=dependency ` +
				`version=2 carries=[1] since=2030-01-02T03:04:05Z remedy="deploy it"`; err != nil || !strings.Contains(out, want) {
				t.Errorf("%v\n%s\nwant\n%s", err, out, want)
			}
			// one namespace would not tell whether a version can go
			if out, err := run("versions", "--namespace", "north"); err == nil || out != "" {
				t.Errorf("a namespace was taken: %q", out)
			}
		})
	}
}
