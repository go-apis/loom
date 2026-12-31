package snapshots_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/cli/snapshots"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/e2e/billing"
	"github.com/go-apis/loom/internal/e2e/billing/loomgen"
)

// payees opens the generated billing service, whose Payee has @pii fields and
// @snapshot(1), with payees whose snapshots are gone.
func payees(t *testing.T, store e2e.ResourceStore, count int) (*loom.Client, *sql.DB, []uuid.UUID) {
	t.Helper()
	keys, err := loom.LocalKeys(bytes.Repeat([]byte("k"), 32))
	if err != nil {
		t.Fatal(err)
	}
	c, err := loom.New(loom.Config{DB: store.DB, SQLitePath: store.SQLitePath, Registry: billing.NewRegistry(), Keys: keys})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	var db *sql.DB
	if store.Postgres() {
		db = stdlib.OpenDBFromPool(store.DB)
	} else if db, err = sql.Open("sqlite", "file:"+store.SQLitePath+"?_pragma=busy_timeout(5000)"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	var ids []uuid.UUID
	for range count {
		id := uuid.New()
		if err := c.Dispatch(t.Context(), &loomgen.RegisterPayee{CommandBase: loom.CommandBase{AggregateID: id, Namespace: "west"},
			Name: "Ada", Tin: "123-45-6789", TinLast4: "6789", BankToken: "tok_1"}); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	if _, err := db.ExecContext(t.Context(), "DELETE FROM loom_snapshots"); err != nil {
		t.Fatal(err)
	}
	return c, db, ids
}

func saved(t *testing.T, db *sql.DB) (n int) {
	t.Helper()
	if err := db.QueryRowContext(t.Context(), "SELECT count(*) FROM loom_snapshots").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func lines(t *testing.T, out string) []loom.SnapshotBackfill {
	t.Helper()
	var all []loom.SnapshotBackfill
	for line := range strings.Lines(out) {
		var r loom.SnapshotBackfill
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatalf("%s: %v", line, err)
		}
		all = append(all, r)
	}
	return all
}

func TestBackfillSnapshots(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		c, db, ids := payees(t, store, 3)
		run := func(args ...string) ([]loom.SnapshotBackfill, error) {
			var out bytes.Buffer
			err := snapshots.Run(t.Context(), c, append([]string{"-aggregate", "Payee"}, args...), &out)
			if strings.Contains(out.String(), "Ada") || strings.Contains(out.String(), "tok_1") {
				t.Fatalf("shows a state: %s", &out)
			}
			return lines(t, out.String()), err
		}

		got, err := run("-batch", "2")
		if err != nil || len(got) != 3 || len(got[0].Batch) != 2 || len(got[1].Batch) != 1 || !got[2].Done || got[2].Apply ||
			got[2].Aggregates[0].Planned != 3 || saved(t, db) != 0 {
			t.Fatalf("plan: %+v, %d saved: %v", got, saved(t, db), err)
		}
		if got, err = run("-apply"); err != nil || got[len(got)-1].Aggregates[0].Saved != 3 || saved(t, db) != 3 {
			t.Fatalf("apply: %+v: %v", got, err)
		}
		var state string
		if err := db.QueryRowContext(t.Context(), "SELECT state FROM loom_snapshots WHERE aggregate_id=$1", ids[0]).Scan(&state); err != nil ||
			strings.Contains(state, "123-45-6789") || strings.Contains(state, "tok_1") || !strings.Contains(state, "bank_token") {
			t.Fatalf("at rest: %s: %v", state, err)
		}
		if p, _, err := c.Load(t.Context(), "Payee", "west", ids[0]); err != nil || p.(*loomgen.Payee).Tin != "123-45-6789" {
			t.Fatal(p, err)
		}
		if got, err = run("-apply", "-rebuild"); err != nil || got[len(got)-1].Aggregates[0].Unchanged != 3 {
			t.Fatalf("rebuild: %+v: %v", got, err)
		}

		if _, err := db.ExecContext(t.Context(), "UPDATE loom_snapshots SET version=9 WHERE aggregate_id=$1", ids[1]); err != nil {
			t.Fatal(err)
		}
		if got, err = run("-apply"); err == nil || len(got[len(got)-1].Failures) != 1 || !got[len(got)-1].Done {
			t.Fatalf("a stream without a snapshot is no error: %+v: %v", got, err)
		}
		for _, bad := range [][]string{{"positional"}, {"-batch", "0"}, {"-batch", "1001"}, {"-after", "Payee"}, {"-aggregate", "Invoice"}} {
			if err := snapshots.Run(t.Context(), c, bad, new(bytes.Buffer)); err == nil {
				t.Fatalf("took %q", bad)
			}
		}
	})
}

// stopAfter cancels the run once the first batch is printed, as ^C would.
type stopAfter struct {
	bytes.Buffer
	cancel func()
}

func (w *stopAfter) Write(p []byte) (int, error) { w.cancel(); return w.Buffer.Write(p) }

func TestBackfillSnapshotsResumes(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		c, db, _ := payees(t, store, 5)
		ctx, cancel := context.WithCancel(t.Context())
		out := &stopAfter{cancel: cancel}
		if err := snapshots.Run(ctx, c, []string{"-apply", "-batch", "2"}, out); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		var last struct {
			Done bool
			Next string
		}
		printed := strings.Split(strings.TrimSpace(out.String()), "\n")
		if err := json.Unmarshal([]byte(printed[len(printed)-1]), &last); err != nil || last.Done || last.Next == "" || saved(t, db) != 2 {
			t.Fatalf("%s: %d saved, %v", out, saved(t, db), err)
		}
		var rest bytes.Buffer
		if err := snapshots.Run(t.Context(), c, []string{"-apply", "-after", last.Next}, &rest); err != nil {
			t.Fatal(err)
		}
		got := lines(t, rest.String())
		if n := got[len(got)-1].Aggregates; saved(t, db) != 5 || n[0].Streams+n[1].Streams != 3 {
			t.Fatalf("%+v, %d saved", got, saved(t, db))
		}
	})
}
