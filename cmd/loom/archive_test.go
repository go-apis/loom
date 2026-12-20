package main

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e/solo"
	"github.com/go-apis/loom/loomtest"
	"github.com/google/uuid"
)

func TestRoadmapArchivecli(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "loom")
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v %s", err, out)
	}
	run := func(t *testing.T, code int, args ...string) []byte {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), bin, append([]string{"archive"}, args...)...)
		var stdout, stderr bytes.Buffer
		cmd.Stdout, cmd.Stderr = &stdout, &stderr
		err := cmd.Run()
		var exit *exec.ExitError
		if err != nil && !errors.As(err, &exit) {
			t.Fatal(err)
		}
		if cmd.ProcessState.ExitCode() != code || (code != 0 && !strings.Contains(stderr.String(), "archive:")) {
			t.Fatalf("%s: exit %v, want %d, stdout=%s stderr=%s", args[0], err, code, &stdout, &stderr)
		}
		if strings.Contains(stderr.String(), "private-canary") || strings.Contains(stdout.String(), "private-canary") {
			t.Fatal("CLI disclosed a private value")
		}
		return stdout.Bytes()
	}
	t.Run("Usage", func(t *testing.T) { run(t, 2, "restore", "--execute") })
	for _, backend := range []string{"SQLite", "PostgreSQL"} {
		t.Run(backend, func(t *testing.T) {
			ctx := t.Context()
			reg := solo.NewRegistry()
			reg.Aggregates[0].ArchiveDays = 1
			agg := reg.Aggregates[0].Name
			cfg := loom.Config{Registry: reg, Retention: 48 * time.Hour}
			service, namespace, aggregate := reg.Service, "west", agg
			var database []string
			var execSQL func(string, ...any)
			var restoredJSON func(int64) string
			if backend == "SQLite" {
				cfg.SQLitePath = loomtest.SQLitePath(t)
				db, err := sql.Open("sqlite", cfg.SQLitePath)
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				execSQL = func(stmt string, args ...any) {
					t.Helper()
					if _, err := db.ExecContext(ctx, stmt, args...); err != nil {
						t.Fatal(err)
					}
				}
				restoredJSON = func(seq int64) string {
					t.Helper()
					var raw string
					if err := db.QueryRowContext(ctx, "SELECT data FROM loom_events WHERE global_seq=? AND archive_state=2", seq).Scan(&raw); err != nil {
						t.Fatal(err)
					}
					return raw
				}
				database = []string{"--sqlite", cfg.SQLitePath}
			} else {
				cfg.DB = loomtest.Postgres(t)
				pg := cfg.DB.Config().ConnConfig
				t.Setenv("PGDATABASE", pg.Database)
				t.Setenv("PGHOST", pg.Host)
				t.Setenv("PGPORT", strconv.Itoa(int(pg.Port)))
				t.Setenv("PGUSER", pg.User)
				t.Setenv("PGPASSWORD", pg.Password)
				execSQL = func(stmt string, args ...any) {
					t.Helper()
					if _, err := cfg.DB.Exec(ctx, stmt, args...); err != nil {
						t.Fatal(err)
					}
				}
				restoredJSON = func(seq int64) string {
					t.Helper()
					var raw string
					if err := cfg.DB.QueryRow(ctx, "SELECT data::text FROM loom_events WHERE global_seq=$1 AND archive_state=2", seq).Scan(&raw); err != nil {
						t.Fatal(err)
					}
					return raw
				}
				database = []string{"--postgres"}
			}
			client, err := loom.New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			if err := client.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			manifest := filepath.Join(t.TempDir(), "archive.json")
			writeManifest := func() {
				t.Helper()
				b, err := json.Marshal(cfg.ArchiveManifest())
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(manifest, b, 0600); err != nil {
					t.Fatal(err)
				}
			}
			writeManifest()
			call := func(code int, action string, extra ...string) []byte {
				t.Helper()
				args := []string{action, "--registry", manifest, "--service", service, "--namespace", namespace, "--aggregate", aggregate}
				args = append(args, database...)
				return run(t, code, append(args, extra...)...)
			}
			id := uuid.NewString()
			other := uuid.NewString()
			insert := func(service, ns, aggregate, id string, at time.Time) {
				var stamp any = at
				if backend == "SQLite" {
					stamp = at.UnixMicro()
				}
				execSQL("INSERT INTO loom_events(service,namespace,aggregate_type,aggregate_id,version,type,at,data) VALUES ($1,$2,$3,$4,1,'Placed',$5,'{\"secret\":42}')", service, ns, aggregate, id, stamp)
			}
			old := time.Now().Add(-72 * time.Hour)
			insert(reg.Service, "west", agg, id, old)
			insert(reg.Service, "east", agg, id, old)
			insert(reg.Service, "west", agg, other, old)
			insert(reg.Service, "west", agg, uuid.NewString(), time.Now())
			insert("another", "west", agg, id, old)
			insert(reg.Service, "west", "Else", id, old)
			preview := func() loom.RetentionPreview {
				t.Helper()
				var p loom.RetentionPreview
				if err := json.Unmarshal(call(0, "preview"), &p); err != nil {
					t.Fatal(err)
				}
				return p
			}
			if p := preview(); p.Hot != 3 || p.Eligible != 2 || p.LastDay != 1 || p.Policy != "Archive after 1d" {
				t.Fatalf("preview %+v", p)
			}
			// The generated Lamp loop uses the deployment fallback and excludes
			// active workflows even if every event is old enough.
			lamp := uuid.NewString()
			insert(reg.Service, "west", "Lamp", lamp, old)
			insert(reg.Service, "west", "Lamp", uuid.NewString(), old)
			execSQL("INSERT INTO loom_loop_due(service,aggregate_type,namespace,aggregate_id,next_look) VALUES($1,'Lamp','west',$2,now())", reg.Service, lamp)
			aggregate = "Lamp"
			if p := preview(); p.Policy != "Archive after 2d (ended only)" || p.Eligible != 1 || p.Hot != 2 {
				t.Fatal(p)
			}
			aggregate = "Unregistered"
			call(2, "preview")
			aggregate = agg
			service = "another"
			call(2, "status")
			service = reg.Service
			t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", filepath.Join(t.TempDir(), "private-canary-missing"))
			call(1, "verify", "--bucket", "private-canary")
			if n, err := client.ArchiveEvents(ctx, agg); err != nil || n != 3 {
				t.Fatalf("archive %d: %v", n, err)
			}
			if got := strings.TrimSpace(string(call(0, "status"))); got != `{"hot":1,"archived":2,"offloaded":0,"pinned":0}` {
				t.Fatal(got)
			}
			verify := func(after int64) loom.ArchiveVerification {
				t.Helper()
				var r loom.ArchiveVerification
				if err := json.Unmarshal(call(0, "verify", "--after", strconv.FormatInt(after, 10), "--limit", "1"), &r); err != nil {
					t.Fatal(err)
				}
				return r
			}
			first := verify(0)
			second := verify(first.LastSequence)
			end := verify(second.LastSequence)
			if first.Verified != 1 || second.Verified != 1 || second.LastSequence <= first.LastSequence || end.Checked != 0 || end.LastSequence != second.LastSequence {
				t.Fatal(first, second, end)
			}
			for _, flags := range [][]string{{"--limit", "251"}, {"--limit", "0"}, {"--after", "-1"}, {"--execute"}} {
				call(2, "verify", flags...)
			}
			for _, flags := range [][]string{{"--execute"}, {"--stream", uuid.Nil.String(), "--execute"}, {"--stream", "*", "--execute"}, {"--stream", "!" + id + "!", "--execute"}, {"--stream", id, "--stream", other, "--execute"}, {"--stream", id, "--after", "1", "--execute"}} {
				call(2, "restore", flags...)
			}
			dry := call(0, "restore", "--stream", id)
			if !bytes.Contains(dry, []byte(`"verified":1`)) || bytes.Contains(dry, []byte("secret")) {
				t.Fatalf("dry run %s", dry)
			}
			cfg.RetentionDryRun = true
			writeManifest()
			call(1, "restore", "--stream", id, "--execute")
			if p := preview(); p.Archived != 2 || p.Pinned != 0 {
				t.Fatal(p)
			}
			cfg.RetentionDryRun = false
			writeManifest()
			for _, n := range []string{"1", "0"} {
				if got := strings.TrimSpace(string(call(0, "restore", "--stream", id, "--execute"))); got != `{"restored":`+n+`}` {
					t.Fatal(got)
				}
			}
			if p := preview(); p.Archived != 1 || p.Pinned != 1 {
				t.Fatal(p)
			}
			var payload struct{ Secret int }
			if err := json.Unmarshal([]byte(restoredJSON(first.LastSequence)), &payload); err != nil || payload.Secret != 42 {
				t.Fatalf("restored payload: %v %+v", err, payload)
			}
			namespace = "east"
			if p := preview(); p.Archived != 1 || p.Pinned != 0 {
				t.Fatal("sibling stream changed", p)
			}
			namespace = "west"
			execSQL("DELETE FROM loom_event_archive WHERE seq=$1", second.LastSequence)
			if got := call(3, "verify"); !bytes.Contains(got, []byte("missing_archive")) {
				t.Fatal(string(got))
			}
			call(3, "restore", "--stream", other)
			call(1, "restore", "--stream", other, "--execute")
			if backend == "SQLite" {
				missing := filepath.Join(t.TempDir(), "missing ?.db")
				database = []string{"--sqlite", missing}
				call(1, "status")
				call(1, "restore", "--execute", "--stream", id)
				if _, err := os.Stat(missing); !errors.Is(err, os.ErrNotExist) {
					t.Fatal("database created", err)
				}
				if err := os.WriteFile(missing, nil, 0600); err != nil {
					t.Fatal(err)
				}
				call(1, "preview")
				if info, err := os.Stat(missing); err != nil || info.Size() != 0 {
					t.Fatal("inspection initialized blank database", err)
				}

			}
		})
	}
}
