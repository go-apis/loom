package e2e_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	migratecli "github.com/go-apis/loom/cli/migrate"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/e2e/books"
	"github.com/go-apis/loom/internal/e2e/replayfixture"
)

// TestMigrateApplyBringsALedger: the deployment command takes the stores that v0.223.0 and v0.225.1 left to this schema, for a service that
// declares a ledger and for one that does not. Nothing that the release stored changes. With a ledger the next command posts a transfer, and
// without one the store gets no table of a ledger.
func TestMigrateApplyBringsALedger(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, release := range []string{"v0.223.0", "v0.225.1"} {
			for _, ledger := range []bool{false, true} {
				name := release + " without a ledger"
				if ledger {
					name = release + " with a ledger"
				}
				t.Run(name, func(t *testing.T) {
					t.Parallel()
					s := store.Own(t)
					if made := "replayfixture/testdata/release." + release; s.DB != nil {
						openRaw(t, s).exec(t, string(unpacked(t, made+".postgres.sql.gz")))
					} else if err := os.WriteFile(s.SQLitePath, unpacked(t, made+".sqlite.gz"), 0o600); err != nil {
						t.Fatal(err)
					}
					cfg, err := replayfixture.NewOutside(time.Now()).Config()
					if err != nil {
						t.Fatal(err)
					}
					if ledger {
						reg := books.NewRegistry()
						cfg.Registry.Ledgers, cfg.Registry.Enums = reg.Ledgers, append(cfg.Registry.Enums, reg.Enums...)
						cfg.Registry.Events = append(cfg.Registry.Events, slices.DeleteFunc(reg.Events, func(e *loom.EventDef) bool { return strings.HasPrefix(e.Name, "Payment") })...)
					}
					c, err := loom.New(on(cfg, s))
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { closes(t, c) })
					raw := openRaw(t, s)
					kept := func() string {
						return strings.Join(slices.Concat(
							raw.strings(t, `SELECT CAST(global_seq AS text) || ' ' || type || ' ' || CAST(data AS text) FROM loom_events ORDER BY global_seq`),
							raw.strings(t, `SELECT key || ' ' || CAST(command AS text) FROM loom_timers ORDER BY key`),
							raw.strings(t, `SELECT runner || ' ' || CAST(envelope AS text) || ' ' || error FROM loom_dead_letters ORDER BY id`)), "\n")
					}
					before := kept()
					if strings.Count(before, "\n") < 5 {
						t.Fatalf("the store of %s has hardly anything: %s", release, before)
					}
					run := func(args ...string) (plan loom.MigrationPlan, err error) {
						var out bytes.Buffer
						err = migratecli.Run(t.Context(), c, args, &out)
						if e := json.Unmarshal(out.Bytes(), &plan); e != nil {
							t.Fatalf("%v: %v, %v", args, err, e)
						}
						return plan, err
					}
					// A service of v0.225.1 has nothing to migrate until it declares a ledger.
					current := !ledger && release == "v0.225.1"
					if plan, err := run("verify"); (err == nil) != current || (plan.Status == "current") != current {
						t.Errorf("verify before apply: %v, %+v", err, plan)
					}
					for range 2 {
						if plan, err := run("apply", "--confirm"); err != nil {
							t.Fatalf("apply: %v, %+v", err, plan)
						}
						if plan, err := run("verify"); err != nil || plan.Status != "current" || len(plan.Changes) != 0 {
							t.Fatalf("verify after apply: %v, %+v", err, plan)
						}
					}
					if after := kept(); after != before {
						t.Errorf("before\n%s\nafter\n%s", before, after)
					}
					var has []string
					for _, table := range raw.tables(t) {
						if strings.HasPrefix(table, "loom_ledger") {
							has = append(has, table)
						}
					}
					slices.Sort(has)
					var want []string
					if ledger { // CHANGELOG.md grants the rights on these: seven, and three for a total
						want = []string{"loom_ledger_accounts", "loom_ledger_balances", "loom_ledger_batch_refusals", "loom_ledger_entries", "loom_ledger_pending",
							"loom_ledger_total_rules", "loom_ledger_total_steps", "loom_ledger_totals", "loom_ledger_transfers", "loom_ledgers"}
					}
					if !slices.Equal(has, want) {
						t.Errorf("the store has the tables %q of ledgers, want %q", has, want)
					}
					if !ledger {
						return
					}
					post := pay(uuid.New(), uuid.New(), 30)
					if err := errors.Join(c.Dispatch(t.Context(), post), c.Dispatch(t.Context(), settle(post.TransferID))); err != nil {
						t.Fatalf("the first transfer: %v", err)
					}
					if got, err := c.Balance(t.Context(), "eu", post.Payee, "USD"); err != nil || got.Balance != 30 {
						t.Errorf("the payee has %+v, %v, want 30", got, err)
					}
				})
			}
		}
	})
}
