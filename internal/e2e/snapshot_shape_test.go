package e2e_test

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/e2e/billing"
	billinggen "github.com/go-apis/loom/internal/e2e/billing/loomgen"
)

// TestSnapshotShapeWithProtectedFields, on generated code: a snapshot written
// before there were fingerprints, and before Payee had its bank token, is not
// loaded. Nor is it by code generated before then, which has no StateShape.
func TestSnapshotShapeWithProtectedFields(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		var db *sql.DB
		if store.Postgres() {
			db = stdlib.OpenDBFromPool(store.DB)
		} else {
			var err error
			if db, err = sql.Open("sqlite", "file:"+store.SQLitePath+"?_pragma=busy_timeout(5000)"); err != nil {
				t.Fatal(err)
			}
		}
		defer db.Close()
		for _, generated := range []bool{true, false} {
			t.Run(map[bool]string{true: "generated", false: "older code"}[generated], func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				defer cancel()
				reg := billing.NewRegistry()
				var shape string
				for _, a := range reg.Aggregates {
					if a.Name == "Payee" {
						if shape = a.StateShape; shape == "" {
							t.Fatal("generated without a fingerprint")
						}
						if !generated {
							a.StateShape = ""
						}
					}
				}
				cli, err := loom.New(loom.Config{DB: store.DB, SQLitePath: store.SQLitePath, Registry: reg, Keys: testKeys(t)})
				if err != nil {
					t.Fatal(err)
				}
				if err := cli.Migrate(ctx); err != nil {
					t.Fatal(err)
				}
				payee := uuid.New()
				register := func(name string) {
					t.Helper()
					if err := cli.Dispatch(ctx, &billinggen.RegisterPayee{
						CommandBase: loom.CommandBase{AggregateID: payee, Namespace: "default"},
						Name:        name, Tin: "123-45-6789", TinLast4: "6789", BankToken: "tok_1",
					}); err != nil {
						t.Fatal(err)
					}
				}
				row := func() (state, wrote string, version int) {
					t.Helper()
					if err := db.QueryRowContext(ctx, `SELECT state, COALESCE(shape, ''), COALESCE(shape_version, 0) FROM loom_snapshots WHERE aggregate_id=$1`, payee).
						Scan(&state, &wrote, &version); err != nil {
						t.Fatal(err)
					}
					return state, wrote, version
				}
				load := func() *billinggen.Payee {
					t.Helper()
					state, _, err := cli.Load(ctx, "Payee", "default", payee)
					if err != nil {
						t.Fatal(err)
					}
					return state.(*billinggen.Payee)
				}

				register("Ada")
				if _, wrote, version := row(); version != 1 || (wrote == shape) != generated || wrote == "" {
					t.Fatalf("wrote shape %q for version %d", wrote, version)
				}
				if _, err := db.ExecContext(ctx, `UPDATE loom_snapshots SET shape=NULL, shape_version=NULL, state='{"name":"Ada","tin_last4":"6789"}' WHERE aggregate_id=$1`, payee); err != nil {
					t.Fatal(err)
				}
				if p := load(); p.Tin != "123-45-6789" || p.BankToken != "tok_1" {
					t.Fatalf("loaded a snapshot without a shape: %+v", p)
				}
				register("Ada Lovelace")
				state, wrote, version := row()
				if version != 2 || wrote == "" || strings.Contains(state, "123-45-6789") || strings.Contains(state, "tok_1") || !strings.Contains(state, "bank_token") {
					t.Fatalf("at rest: %s, shape %q for version %d", state, wrote, version)
				}
				if err := cli.Shred(ctx, "default", payee); err != nil {
					t.Fatal(err)
				}
				if p := load(); p.Name != "Ada Lovelace" || p.Tin != "" || p.BankToken != "" {
					t.Fatalf("after the shred: %+v", p)
				}
			})
		}
	})
}
