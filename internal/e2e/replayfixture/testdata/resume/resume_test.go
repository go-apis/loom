package loom_test

import (
	"compress/gzip"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e/replayfixture"
)

// TestResumeFixture is not part of this repository's tests: resume.sh runs it in
// v0.223.0 and in this checkout, and compares what they write. Each starts a
// client on the store that v0.223.0 left, with fakes that answer, and lets it
// work for five minutes of a simulated clock from the time given. A process has
// one time only: Loom has a lock that belongs to one bubble.
func TestResumeFixture(t *testing.T) {
	at, err := time.Parse(time.RFC3339, os.Getenv("LOOM_RESUME_FROM"))
	if err != nil {
		t.Fatal(err)
	}
	store := filepath.Join(t.TempDir(), "made.db")
	unpack(t, os.Getenv("LOOM_FIXTURE"), store)
	synctest.Test(t, func(t *testing.T) { resume(t, store, at) })
	out := strings.Join(dump(t, store), "\n") + "\n"
	if err := os.WriteFile(os.Getenv("LOOM_RESUME_OUT"), []byte(out), 0o644); err != nil {
		t.Fatal(err)
	}
}

func unpack(t *testing.T, from, to string) {
	t.Helper()
	packed, err := os.Open(from)
	if err != nil {
		t.Fatal(err)
	}
	defer packed.Close()
	r, err := gzip.NewReader(packed)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(to, raw, 0o600); err != nil {
		t.Fatal(err)
	}
}

func resume(t *testing.T, store string, at time.Time) {
	time.Sleep(time.Until(at))
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	cfg, err := replayfixture.NewOutside(at).Config()
	if err != nil {
		t.Fatal(err)
	}
	cfg.SQLitePath = store
	declareVersions(cfg.Registry)
	c, err := loom.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.Start(ctx, 500*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * time.Minute)
	// After the plan's deadline there is no more to resume or to finish.
	if at.Before(time.Date(2026, 3, 6, 0, 0, 0, 0, time.UTC)) {
		run, _, err := c.OperationRunControl(ctx, replayfixture.Release, "B")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.InterveneOperationChild(ctx, replayfixture.Release, "B", "soak", loom.OperationIntervention{
			Action: loom.OperationResumeChild, Actor: "operator", Reason: "the rig is free", ExpectedVersion: run.Version}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Minute)
		for _, child := range []string{"unit", "soak"} {
			ok, err := c.FinishOperationChild(ctx, replayfixture.Release, "B", child, 1, loom.OperationFinish{Result: json.RawMessage(`{"ok":true}`)})
			if err != nil || !ok {
				t.Fatalf("the finish of %s: accepted %t, %v", child, ok, err)
			}
		}
	}
	time.Sleep(2 * time.Minute)
	stop()
	synctest.Wait()
	if err := loom.CloseSQLite(c); err != nil {
		t.Error(err)
	}
}

// dump is what the build left, by columns that both have. Events that several
// runners write at once have no fixed order, so the lines are sorted, and a
// deadline is cut to the minute. The place in the log of an event after the
// store's last, and the provider key that follows from it, are left out, as is
// the time of a retry that is armed again, which has a random part, and that of the
// next look, a minute after whenever the last one was. So is the pending batch: v0.223.0 never finished one on SQLite, and ran it at
// each poll.
func dump(t *testing.T, store string) (out []string) {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+store)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	add := func(what, query string) {
		rows, err := db.Query(query)
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		defer rows.Close()
		n := 0
		for rows.Next() {
			var line string
			if err := rows.Scan(&line); err != nil {
				t.Fatalf("%s: %v", what, err)
			}
			out = append(out, what+" "+line)
			n++
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			out = append(out, what+" none")
		}
	}
	add("command", `SELECT aggregate_type || ' ' || type || ' kind=' || json_extract(CAST(data AS text), '$.kind') || ' text=' || json_extract(CAST(data AS text), '$.text')
		|| ' cause=' || CASE WHEN causation_id LIKE 'evt:%' THEN 'evt' ELSE coalesce(causation_id, '') END FROM loom_events WHERE json_extract(CAST(data AS text), '$.kind') <> 'batched'`)
	add("wait", `SELECT aggregate_type || ' ' || CAST(waits AS text) FROM loom_loop_due`)
	add("approval", `SELECT name || ' ' || status || ' ' || (deadline/60000000) FROM loom_approvals`)
	add("agent", `SELECT name || ' ' || status || ' ' || (deadline/60000000) FROM loom_agents`)
	add("timer", `SELECT command_type || ' ' || CASE WHEN command_type = 'loom:retry' AND fire_at/1000000 <> 1772463600 THEN 'armed again' ELSE fire_at/1000000 END FROM loom_timers`)
	add("effect", `SELECT scope || ' ' || key || ' ' || coalesce(provider_key, '') || ' ' || status || ' ' || coalesce(CAST(result AS text), '') FROM loom_effects`)
	add("letter", `SELECT runner || ' ' || error FROM loom_dead_letters`)
	add("repair", `SELECT CAST(state AS text) FROM loom_operation_repairs`)
	add("child", `SELECT operation_id || ' ' || json_extract(c.value, '$.id') || ' ' || json_extract(c.value, '$.status') || ' attempt=' || json_extract(c.value, '$.attempt')
		|| ' deadline=' || json_extract(c.value, '$.deadline') || ' joined=' || joined FROM loom_operation_runs, json_each(CAST(state AS text), '$.children') c`)
	last := 0 // of what v0.223.0 left: the scenario's visit
	if err := db.QueryRow(`SELECT global_seq FROM loom_events WHERE json_extract(CAST(data AS text), '$.kind') = 'visited'`).Scan(&last); err != nil {
		t.Fatal(err)
	}
	seq := regexp.MustCompile(`/replay:(\d+)( announce [0-9a-f]{64})?`)
	wait := regexp.MustCompile(`(T\d\d:\d\d):[0-9.]+Z`)
	for i, line := range out {
		line = seq.ReplaceAllStringFunc(line, func(found string) string {
			m := seq.FindStringSubmatch(found)
			if n, _ := strconv.Atoi(m[1]); n <= last {
				return found
			} else if m[2] != "" {
				return "/replay:new announce"
			}
			return "/replay:new"
		})
		out[i] = wait.ReplaceAllString(line, "$1")
	}
	slices.Sort(out)
	return append(out, fmt.Sprintf("%d lines", len(out)))
}
